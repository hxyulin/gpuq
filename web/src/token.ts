const KEY = "gpuq-token";

/**
 * Takes the token from a `gpuq url` link (`/#token=…`), stores it and strips
 * it from the address bar, then returns the stored token.
 */
export function initToken(): string | null {
  try {
    const m = location.hash.match(/token=([0-9A-Za-z_-]+)/);
    if (m) {
      localStorage.setItem(KEY, m[1]);
      history.replaceState(null, "", location.pathname + location.search);
    }
    return localStorage.getItem(KEY);
  } catch {
    return null;
  }
}

export function saveToken(token: string) {
  try {
    localStorage.setItem(KEY, token);
  } catch {
    // Private windows may refuse storage; the token lasts for this page.
  }
}
