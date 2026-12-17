// chrome-extension/account.js
// Sign-in for the extension. Same accounts as the Streamlit frontend: both talk to the server's /auth/* routes.
// This file only keeps the sign-in (token + user) in chrome.storage.local and calls the server. The password is
// sent once and never stored. Loaded after config.js, before content.js.

const Account = (() => {
  const KEY = 'account';

  // Base URL (no trailing slash): the Gist-discovered tunnel URL if there is one, else API_BASE from config.js.
  async function getApiBase() {
    if (GIST_CONFIG_URL) {
      const { api_base } = await chrome.storage.local.get('api_base');
      if (api_base) return api_base;
    }
    return API_BASE;
  }

  async function saved() {
    return (await chrome.storage.local.get(KEY))[KEY] || null;
  }

  async function forget() {
    await chrome.storage.local.remove(KEY);
  }

  // Calls the server. Returns {ok, status, data}; a network failure gives {ok:false, status:0, data:{error}}.
  async function call(method, path, body, token) {
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), FETCH_TIMEOUT_MS);
    try {
      const headers = { 'Content-Type': 'application/json' };
      if (token) headers.Authorization = 'Bearer ' + token;
      const res = await fetch((await getApiBase()) + path, {
        method, headers, signal: ctrl.signal, body: body ? JSON.stringify(body) : undefined,
      });
      return { ok: res.ok, status: res.status, data: await res.json().catch(() => ({})) };
    } catch (_) {
      return { ok: false, status: 0, data: { error: 'Cannot reach the server.' } };
    } finally {
      clearTimeout(timer);
    }
  }

  // The token Streamlit saved in its sign-in cookie (read by the background script), or ''.
  async function frontendToken() {
    if (!FRONTEND_URL) return '';
    try {
      return (await chrome.runtime.sendMessage({ type: 'GET_FRONTEND_TOKEN' }))?.token || '';
    } catch (_) {
      return '';
    }
  }

  async function start(path, body) {
    const r = await call('POST', path, body);
    if (r.ok) await chrome.storage.local.set({ [KEY]: { token: r.data.token, user: r.data.user } });
    return r.ok ? { ok: true, user: r.data.user } : { ok: false, error: r.data.error || 'Failed.' };
  }

  return {
    getApiBase,
    signIn: (email, password) => start('/auth/sign-in', { email, password }),
    signUp: (email, name, password) => start('/auth/sign-up', { email, name, password }),

    // {token, user} when signed in, else null. Being signed in to Streamlit counts: its token wins,
    // so the extension follows whoever is signed in there. A token the server no longer accepts is
    // dropped; a server that cannot be reached keeps the saved sign-in (probably just offline).
    async current() {
      const cookieToken = await frontendToken();
      if (cookieToken && cookieToken !== (await saved())?.token) {
        const r = await call('GET', '/auth/me', null, cookieToken);
        if (r.ok) {
          const account = { token: cookieToken, user: r.data };
          await chrome.storage.local.set({ [KEY]: account });
          return account;
        }
      }
      const account = await saved();
      if (!account) return null;
      const r = await call('GET', '/auth/me', null, account.token);
      if (r.status === 401) { await forget(); return null; }
      return account;
    },

    async token() { return (await saved())?.token || ''; },

    async signOut() {
      const account = await saved();
      await forget();
      if (account) await call('POST', '/auth/sign-out', null, account.token);
    },

    forget,
  };
})();
