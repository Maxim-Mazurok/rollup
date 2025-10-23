import { createFilter } from '@rollup/pluginutils';
import path from 'node:path';
import process from 'node:process';
import { rollupInternal } from '../rollup/rollup';
import type {
	ChangeEvent,
	MergedRollupOptions,
	OutputOptions,
	RollupBuild,
	RollupCache,
	RollupWatcher,
	WatcherOptions
} from '../rollup/types';
import type { WatchRunSignal } from '../rollup/watchRunSignal';
import { isWatchAbortError, WatchAbortError, WatchRunController } from '../rollup/watchRunSignal';
import { FileWatcher } from './fileWatcher';

const eventsRewrites: Record<ChangeEvent, Record<ChangeEvent, ChangeEvent | 'buggy' | null>> = {
	create: {
		create: 'buggy',
		delete: null, //delete file from map
		update: 'create'
	},
	delete: {
		create: 'update',
		delete: 'buggy',
		update: 'buggy'
	},
	update: {
		create: 'buggy',
		delete: 'delete',
		update: 'update'
	}
};

const WATCH_DEBUG_LOG_PREFIX = '[watch-debug]';

function logWatchDebug(message: string, details?: Record<string, unknown>): void {
	if (process.env.ROLLUP_WATCH_DEBUG !== 'true') return;
	if (details) {
		console.info(`${WATCH_DEBUG_LOG_PREFIX} ${message}`, details);
		return;
	}
	console.info(`${WATCH_DEBUG_LOG_PREFIX} ${message}`);
}

export class Watcher {
	readonly emitter: RollupWatcher;

	private buildDelay = 0;
	private buildTimeout: ReturnType<typeof setTimeout> | null = null;
	private closed = false;
	private readonly invalidatedIds = new Map<string, ChangeEvent>();
	private currentRunController: WatchRunController | null = null;
	private rerun = false;
	private running = true;
	private readonly tasks: Task[];

	constructor(optionsList: readonly MergedRollupOptions[], emitter: RollupWatcher) {
		this.emitter = emitter;
		emitter.close = this.close.bind(this);
		emitter.abortCurrentRun = this.abortCurrentRun.bind(this);
		this.tasks = optionsList.map(options => new Task(this, options));
		logWatchDebug('Watcher initialised', {
			buildDelay: this.buildDelay,
			configCount: optionsList.length
		});
		for (const { watch } of optionsList) {
			if (watch && typeof watch.buildDelay === 'number') {
				this.buildDelay = Math.max(this.buildDelay, watch.buildDelay!);
			}
		}
		logWatchDebug('Scheduling initial run');
		process.nextTick(() => this.run());
	}

	async close(): Promise<void> {
		if (this.closed) return;
		this.closed = true;
		if (this.buildTimeout) clearTimeout(this.buildTimeout);
		this.currentRunController?.abort();
		for (const task of this.tasks) {
			task.close();
		}
		await this.emitter.emit('close');
		this.emitter.removeAllListeners();
	}

	private abortCurrentRun(): void {
		if (!this.running) return;
		this.currentRunController?.abort();
		for (const task of this.tasks) {
			task.abort();
		}
	}

	invalidate(
		file?: { event: ChangeEvent; id: string },
		options: { immediate?: boolean } = {}
	): void {
		if (file) {
			logWatchDebug('Invalidate called for file change', {
				event: file.event,
				id: file.id
			});
			const previousEvent = this.invalidatedIds.get(file.id);
			const event = previousEvent ? eventsRewrites[previousEvent][file.event] : file.event;

			if (event === 'buggy') {
				//TODO: throws or warn? Currently just ignore, uses new event
				this.invalidatedIds.set(file.id, file.event);
			} else if (event === null) {
				this.invalidatedIds.delete(file.id);
			} else {
				this.invalidatedIds.set(file.id, event);
			}
		}
		if (this.running) {
			this.rerun = true;
			this.currentRunController?.abort();
			logWatchDebug('Abort requested during running watcher');
			return;
		}

		if (this.buildTimeout) clearTimeout(this.buildTimeout);
		logWatchDebug('Scheduling delayed invalidation run', {
			buildDelay: this.buildDelay,
			immediate: options.immediate === true
		});

		if (options.immediate || this.buildDelay === 0) {
			logWatchDebug('Executing pending invalidations immediately');
			this.executePendingInvalidations();
			return;
		}

		this.buildTimeout = setTimeout(() => {
			this.buildTimeout = null;
			logWatchDebug('Executing pending invalidations after delay');
			this.executePendingInvalidations();
		}, this.buildDelay);
	}

	private async run(): Promise<void> {
		logWatchDebug('Watcher run started');
		const runController = new WatchRunController();
		this.currentRunController = runController;
		this.running = true;
		let aborted = false;

		await this.emitter.emit('event', {
			code: 'START'
		});

		try {
			for (const task of this.tasks) {
				logWatchDebug('Running task', {
					input: task.getInputDescription()
				});
				await task.run(runController.signal);
			}
		} catch (error: unknown) {
			if (isWatchAbortError(error)) {
				logWatchDebug('Watcher run aborted before completion');
				aborted = true;
			} else {
				logWatchDebug('Watcher run failed with error', {
					error: error instanceof Error ? error.message : String(error)
				});
				this.running = false;
				this.currentRunController = null;
				throw error;
			}
		}

		this.running = false;
		this.currentRunController = null;
		logWatchDebug('Watcher run finished', {
			aborted
		});
		await this.emitter.emit('event', {
			code: 'END'
		});
		if (this.rerun) {
			logWatchDebug('Watcher rerun requested', {
				aborted
			});
			this.rerun = false;
			this.invalidate(undefined, { immediate: aborted });
		}
	}

	private executePendingInvalidations(): void {
		this.buildTimeout = null;
		logWatchDebug('Processing pending invalidations', {
			count: this.invalidatedIds.size
		});
		void (async () => {
			try {
				const pendingInvalidations = [...this.invalidatedIds];
				await Promise.all(
					pendingInvalidations.map(([id, event]) => this.emitter.emit('change', id, { event }))
				);
				this.invalidatedIds.clear();
				logWatchDebug('Invalidation processing succeeded');
				await this.emitter.emit('restart');
				this.emitter.removeListenersForCurrentRun();
				logWatchDebug('Triggering watcher run after restart event');
				this.run();
			} catch (error: any) {
				if (isWatchAbortError(error)) {
					logWatchDebug(
						'Invalidation processing interrupted by watch abort signal; scheduling rerun'
					);
					this.emitter.removeListenersForCurrentRun();
					this.run();
					return;
				}
				this.invalidatedIds.clear();
				logWatchDebug('Invalidation processing failed', {
					error: error instanceof Error ? error.message : String(error)
				});
				await this.emitter.emit('event', {
					code: 'ERROR',
					error,
					result: null
				});
				await this.emitter.emit('event', {
					code: 'END'
				});
			}
		})();
	}
}

export class Task {
	cache: RollupCache = { modules: [] };
	watchFiles: string[] = [];

	private closed = false;
	private abortCurrentRunReject: (() => void) | null = null;
	private readonly fileWatcher: FileWatcher;
	private filter: (id: string) => boolean;
	private invalidated = true;
	private readonly options: MergedRollupOptions;
	private readonly outputFiles: string[];
	private readonly outputs: OutputOptions[];
	private skipWrite: boolean;
	private watched = new Set<string>();
	private readonly watcher: Watcher;
	private readonly watchOptions: WatcherOptions;

	constructor(watcher: Watcher, options: MergedRollupOptions) {
		this.watcher = watcher;
		this.options = options;

		this.skipWrite = Boolean(options.watch && options.watch.skipWrite);
		this.outputs = this.options.output;
		this.outputFiles = this.outputs.map(output => {
			if (output.file || output.dir) return path.resolve(output.file || output.dir!);
			return undefined as never;
		});

		this.watchOptions = this.options.watch || {};
		this.filter = createFilter(this.watchOptions.include, this.watchOptions.exclude);
		this.fileWatcher = new FileWatcher(this, {
			...this.watchOptions.chokidar,
			disableGlobbing: true,
			ignoreInitial: true
		});
	}

	getInputDescription(): MergedRollupOptions['input'] {
		return this.options.input;
	}

	close(): void {
		this.closed = true;
		this.fileWatcher.close();
	}

	abort(): void {
		if (!this.abortCurrentRunReject) return;
		logWatchDebug('Task abort requested', {
			input: this.getInputDescription()
		});
		const reject = this.abortCurrentRunReject;
		this.abortCurrentRunReject = null;
		reject();
	}

	invalidate(id: string, details: { event: ChangeEvent; isTransformDependency?: boolean }): void {
		this.invalidated = true;
		if (details.isTransformDependency) {
			for (const module of this.cache.modules) {
				if (!module.transformDependencies.includes(id)) continue;
				// effective invalidation
				module.originalCode = null as never;
			}
		}
		this.watcher.invalidate({ event: details.event, id });
		this.watchOptions.onInvalidate?.(id);
	}

	async run(runSignal: WatchRunSignal): Promise<void> {
		runSignal.throwIfAborted();
		if (!this.invalidated) return;
		const inputDescription = this.getInputDescription();
		logWatchDebug('Task run started', {
			input: inputDescription
		});
		this.invalidated = false;

		const options = {
			...this.options,
			cache: this.cache
		};

		const start = Date.now();

		await this.watcher.emitter.emit('event', {
			code: 'BUNDLE_START',
			input: this.options.input,
			output: this.outputFiles
		});
		let result: RollupBuild | null = null;
		const abortError = new WatchAbortError();
		let removeAbortListener: (() => void) | undefined;
		const abortPromise = new Promise<RollupBuild>((_, reject) => {
			this.abortCurrentRunReject = () => {
				logWatchDebug('Abort promise rejected for task', {
					input: inputDescription
				});
				reject(abortError);
			};
			removeAbortListener = runSignal.onAbort(() => reject(abortError));
		});
		logWatchDebug('Starting rollupInternal build', {
			input: inputDescription
		});
		const buildPromise = rollupInternal(options, this.watcher.emitter, runSignal);

		try {
			result = await Promise.race([buildPromise, abortPromise]);
			runSignal.throwIfAborted();
			logWatchDebug('Task build completed', {
				input: inputDescription
			});
			if (this.closed) {
				logWatchDebug('Task closed after build', {
					input: inputDescription
				});
				return;
			}
			this.updateWatchedFiles(result);
			runSignal.throwIfAborted();
			if (!this.skipWrite) {
				logWatchDebug('Task starting write phase', {
					input: inputDescription
				});
				await Promise.all(this.outputs.map(output => result!.write(output)));
				if (this.closed) {
					logWatchDebug('Task closed during write phase', {
						input: inputDescription
					});
					return;
				}
				this.updateWatchedFiles(result!);
			}
			await this.watcher.emitter.emit('event', {
				code: 'BUNDLE_END',
				duration: Date.now() - start,
				input: this.options.input,
				output: this.outputFiles,
				result
			});
		} catch (error: any) {
			if (isWatchAbortError(error)) {
				logWatchDebug('Task run aborted before completion', {
					input: inputDescription
				});
				this.invalidated = true;
				buildPromise
					.then(completedResult => completedResult.close().catch(() => {}))
					.catch(() => {});
				return;
			}
			if (!this.closed) {
				if (Array.isArray(error.watchFiles)) {
					for (const id of error.watchFiles) {
						this.watchFile(id);
					}
				}
				if (error.id) {
					this.cache.modules = this.cache.modules.filter(module => module.id !== error.id);
				}
			}
			await this.watcher.emitter.emit('event', {
				code: 'ERROR',
				error,
				result
			});
		} finally {
			if (removeAbortListener) {
				logWatchDebug('Removing abort listener for task', {
					input: inputDescription
				});
				removeAbortListener();
			}
			this.abortCurrentRunReject = null;
			logWatchDebug('Task run finished', {
				input: inputDescription
			});
		}
	}

	private updateWatchedFiles(result: RollupBuild) {
		const previouslyWatched = this.watched;
		this.watched = new Set();
		this.watchFiles = result.watchFiles;
		this.cache = result.cache!;
		for (const id of this.watchFiles) {
			this.watchFile(id);
		}
		for (const module of this.cache.modules) {
			for (const depId of module.transformDependencies) {
				this.watchFile(depId, true);
			}
		}
		for (const id of previouslyWatched) {
			if (!this.watched.has(id)) {
				this.fileWatcher.unwatch(id);
			}
		}
	}

	private watchFile(id: string, isTransformDependency = false) {
		if (!this.filter(id)) return;
		this.watched.add(id);

		if (this.outputFiles.includes(id)) {
			throw new Error('Cannot import the generated bundle');
		}

		// this is necessary to ensure that any 'renamed' files
		// continue to be watched following an error
		this.fileWatcher.watch(id, isTransformDependency);
	}
}
