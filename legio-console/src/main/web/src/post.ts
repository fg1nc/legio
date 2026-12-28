export const post = <T>(url: string, form: Record<string, string>) =>
  api<T>(url, { method: "POST", body: new URLSearchParams(form) });
