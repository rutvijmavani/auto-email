// chrome-extension/account_cookie.js
// Background side of sign-in sharing: content scripts cannot read cookies, so they ask here.
// Answers GET_FRONTEND_TOKEN with the token in the Streamlit frontend's sign-in cookie.
// Loaded by background.js (importScripts) after config.js.

chrome.runtime.onMessage.addListener((msg, _sender, sendResponse) => {
  if (msg.type !== 'GET_FRONTEND_TOKEN') return false;
  if (!FRONTEND_URL) { sendResponse({ token: '' }); return false; }
  chrome.cookies.get({ url: FRONTEND_URL, name: AUTH_COOKIE_NAME })
    .then((cookie) => sendResponse({ token: cookie?.value || '' }))
    .catch(() => sendResponse({ token: '' }));
  return true;  // answer arrives later
});
