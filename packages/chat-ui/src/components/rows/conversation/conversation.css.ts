import { style } from '@vanilla-extract/css';
import { vars } from '@styles/theme.css';

export const row = style({
  display: 'flex',
  alignItems: 'center',
  minWidth: 0,
});
export const stop = style({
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
    '&:hover': { color: vars.fgError, background: vars.bg1 },
  },
  '@media': { '(hover: none)': { opacity: 1 } },
});
