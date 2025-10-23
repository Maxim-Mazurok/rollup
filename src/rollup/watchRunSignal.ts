export const WATCH_ABORT_ERROR_CODE = 'WATCH_ABORTED_RUN';

export class WatchAbortError extends Error {
	readonly code = WATCH_ABORT_ERROR_CODE;

	constructor() {
		super('Watch build aborted due to invalidation');
		this.name = 'WatchAbortError';
	}
}

export interface WatchRunSignal {
	readonly aborted: boolean;
	onAbort(listener: () => void): () => void;
	throwIfAborted(): void;
}

export class WatchRunController {
	private abortedInternally = false;
	private readonly abortListeners = new Set<() => void>();
	readonly signal: WatchRunSignal = new WatchRunSignalImpl(this);

	abort(): void {
		if (this.abortedInternally) {
			return;
		}
		this.abortedInternally = true;
		for (const listener of this.abortListeners) {
			try {
				listener();
			} catch {
				// Ignore listener failures to avoid masking the abort.
			}
		}
		this.abortListeners.clear();
	}

	registerAbortListener(listener: () => void): () => void {
		if (this.abortedInternally) {
			listener();
			return () => {};
		}
		this.abortListeners.add(listener);
		return () => {
			this.abortListeners.delete(listener);
		};
	}

	isAborted(): boolean {
		return this.abortedInternally;
	}

	throwIfAborted(): void {
		if (this.abortedInternally) {
			throw new WatchAbortError();
		}
	}
}

class WatchRunSignalImpl implements WatchRunSignal {
	constructor(private readonly controller: WatchRunController) {}

	get aborted(): boolean {
		return this.controller.isAborted();
	}

	onAbort(listener: () => void): () => void {
		return this.controller.registerAbortListener(listener);
	}

	throwIfAborted(): void {
		this.controller.throwIfAborted();
	}
}

export const isWatchAbortError = (value: unknown): value is WatchAbortError =>
	value instanceof WatchAbortError ||
	(!!value &&
		typeof value === 'object' &&
		(value as { code?: unknown }).code === WATCH_ABORT_ERROR_CODE);
