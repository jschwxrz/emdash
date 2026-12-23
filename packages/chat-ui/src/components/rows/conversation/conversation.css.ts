import { style } from '@vanilla-extract/css';
import { vars } from '@styles/theme.css';

export const row = style({
  display: 'flex',
  alignItems: 'center',
  minWidth: 0,
});
const action = style({
  display: 'grid',
  placeItems: 'center',
  border: 0,
  borderRadius: vars.radiusMd,
  background: 'transparent',
  color: vars.fgMuted,
  cursor: 'pointer',
  width: 32,
  height: 32,
  flexShrink: 0,
  opacity: 0,
  selectors: {
    [`${row}:hover &, ${row}:focus-within &`]: { opacity: 1 },
    '&:focus-visible': { outline: '2px solid ' + vars.link },
    '&:hover': { background: vars.bg1 },
  },
  '@media': { '(hover: none)': { opacity: 1 } },
});
export const stop = style([action, { selectors: { '&:hover': { color: vars.fgError } } }]);
export const pin = style([
  action,
  { selectors: { '&[aria-pressed=true], &:hover': { opacity: 1, color: vars.fgBody } } },
]);
