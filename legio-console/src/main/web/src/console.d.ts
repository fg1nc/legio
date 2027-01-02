// What the page of the console (console.js) gives this module.

/** fetch with the session token: the JSON answer, or an Error with the message of the console. */
declare function api<T>(url: string, init?: RequestInit): Promise<T>;
/** Reason to display for a failed request, shared with the server UI. */
declare function requestMessage(error: unknown): string;
/** A size in o, Kio, Mio… */
declare function bytes(n: number): string;
declare const withToken: (path: string, params: Record<string, string>) => string;
