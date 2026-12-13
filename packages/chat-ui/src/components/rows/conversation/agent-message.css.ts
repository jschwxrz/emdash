import { style } from '@vanilla-extract/css';
import { vars } from '@styles/theme.css';

export const headerHeight = 36;
export const width = 560;
export const maxHeight = 240;
export const pad = 12;

export const bubble = style({
  width: 'fit-content',
  maxWidth: `min(100%, ${width}px)`,
  marginLeft: 'auto',
  background: vars.bg1,
  color: vars.fgBody,
  borderRadius: 18,
  overflow: 'hidden',
  selectors: {
    '&[data-open=true]': { width: '100%', paddingBottom: pad, borderRadius: vars.radiusMd },
  },
});
export const header = style({ display: 'flex', alignItems: 'center', height: headerHeight });
const button = style({
  display: 'inline-flex',
  alignItems: 'center',
  justifyContent: 'center',
  height: '100%',
  color: 'inherit',
  font: 'inherit',
  cursor: 'pointer',
  background: 'transparent',
  padding: 0,
  border: 0,
  selectors: {
    '&:hover': { background: vars.bg2 },
    '&:focus-visible': { outline: '2px solid ' + vars.link, outlineOffset: -2 },
  },
});
export const disclosure = style([
  button,
  { gap: 7, padding: '0 10px 0 12px', minWidth: 0, flex: 1, justifyContent: 'flex-start' },
]);
export const title = style({
  minWidth: 0,
  whiteSpace: 'nowrap',
  textOverflow: 'ellipsis',
  overflow: 'hidden',
});
export const label = style({ color: vars.fgMuted, fontSize: '0.92em' });
export const icon = style({ width: 17, height: 17, flexShrink: 0, objectFit: 'contain' });
export const open = style([button, { width: 32, flexShrink: 0, color: vars.fgMuted }]);
export const chevron = style({
  flexShrink: 0,
  color: vars.fgMuted,
  selectors: { [`${disclosure}[aria-expanded=true] &`]: { transform: 'rotate(180deg)' } },
});
export const body = style({
  margin: '0 ' + pad + 'px',
  overflow: 'auto',
  maxHeight,
  overscrollBehavior: 'contain',
  userSelect: 'text',
});
