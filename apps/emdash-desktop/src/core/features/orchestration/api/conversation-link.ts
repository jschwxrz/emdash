const prefix = 'emdash-conversation://open/';

export function conversationLink(id: string, title?: string | null) {
  const label =
    title
      ?.replace(/[\p{Cc}\p{Cf}]/gu, ' ')
      .trim()
      .slice(0, 160) || 'Open conversation';
  return (
    '[' +
    label.replace(/[\\[\]*_~`<>]/g, '\\$&') +
    '](' +
    prefix +
    encodeURIComponent(id).replaceAll('(', '%28').replaceAll(')', '%29') +
    ')'
  );
}

export function conversationLinkTarget(href: string) {
  if (!href.startsWith(prefix)) return;
  const encoded = href.slice(prefix.length);
  if (!encoded || /[/?#]/.test(encoded)) return;
  try {
    const id = decodeURIComponent(encoded);
    if (id.length <= 256 && !/[\p{Cc}\p{Cf}]/u.test(id)) return id;
  } catch {
    // Invalid escape in an untrusted Markdown URL.
  }
}
