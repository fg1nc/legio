// What the page of the console (console.js) gives this module.

/** fetch with the session token: the JSON answer, or an Error with the message of the console. */
declare function api<T>(url: string, init?: RequestInit): Promise<T>;
/** A size in o, Kio, Mio… */
declare function bytes(n: number): string;
declare const withToken: (path: string, params: Record<string, string>) => string;
