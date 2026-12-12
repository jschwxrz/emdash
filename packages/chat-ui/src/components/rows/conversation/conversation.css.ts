import { style } from '@vanilla-extract/css';
import { vars } from '@styles/theme.css';

export const height = 32;
export const row = style({
  display: 'flex',
  alignItems: 'center',
  height,
  minWidth: 0,
  borderRadius: vars.radiusMd,
  color: vars.fgMuted,
  fontSize: vars.typeBodyFontSize,
  selectors: { '&:hover, &:focus-within': { background: vars.bg1 } },
});
const button = style({
  border: 0,
  background: 'transparent',
  color: 'inherit',
  font: 'inherit',
  cursor: 'pointer',
  height: '100%',
  display: 'flex',
  alignItems: 'center',
  justifyContent: 'center',
  borderRadius: vars.radiusMd,
  selectors: {
    '&:focus-visible': { outline: '2px solid ' + vars.link, outlineOffset: -2 },
    '&:disabled': { cursor: 'default', color: vars.fgPassive },
  },
});
export const open = style([
  button,
  {
    flex: 1,
    minWidth: 0,
    padding: '0 6px',
    gap: 7,
    justifyContent: 'flex-start',
    whiteSpace: 'nowrap',
    selectors: { '&:hover:not(:disabled)': { color: vars.fgBody } },
  },
]);
export const title = style({
  minWidth: 0,
  overflow: 'hidden',
  textOverflow: 'ellipsis',
  textAlign: 'left',
});
export const status = style({
  color: vars.fgPassive,
  fontVariantNumeric: 'tabular-nums',
  fontSize: '0.92em',
});
export const indicator = style({
  width: 14,
  flexShrink: 0,
  display: 'inline-flex',
  justifyContent: 'center',
  selectors: {
    '&[data-status=running]': { color: vars.link },
    '&[data-status=completed]': { color: vars.diffAdded },
    '&[data-status=failed]': { color: vars.fgError },
  },
});
export const stop = style([
  button,
  {
    width: 32,
    flexShrink: 0,
    opacity: 0,
    selectors: {
      [`${row}:hover &, ${row}:focus-within &`]: { opacity: 1 },
      '&:hover': { color: vars.fgError },
    },
    '@media': { '(hover: none)': { opacity: 1 } },
  },
]);
