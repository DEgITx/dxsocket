/** Generates a sid, token or upload id: 128 random bits, base64url (PROTOCOL.md §5.3). */
export function newId() {
  const bytes = globalThis.crypto.getRandomValues(new Uint8Array(16));
  let s = '';
  for (const b of bytes) s += String.fromCharCode(b);
  return btoa(s).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}
