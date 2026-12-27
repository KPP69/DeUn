/**
 * Pure windowing math for DataTable virtual scrolling (F4).
 *
 * The table renders only the rows around the viewport plus an
 * overscan margin; spacer rows above and below reserve the space of
 * the rows that are not in the DOM. Heights come from measurement
 * when available and fall back to the caller's estimate, so a row
 * whose height was never measured still gets a sane slot.
 */
export type WindowResult = {
  /** First rendered row index (inclusive). */
  start: number;
  /** One past the last rendered row index (exclusive). */
  end: number;
  /** Height reserved above the rendered window. */
  offsetBefore: number;
  /** Height reserved below the rendered window. */
  offsetAfter: number;
  /** Total height of all rows. */
  totalHeight: number;
};

/** O(1) fixed-height windowing for uniform-row tables (zero O(N) array allocation). */
export function computeFixedWindow(
  count: number,
  rowHeight: number,
  scrollTop: number,
  viewportHeight: number,
  overscan: number,
): WindowResult {
  const safeCount = Number.isFinite(count) ? Math.floor(count) : 0;
  if (safeCount <= 0) {
    return { start: 0, end: 0, offsetBefore: 0, offsetAfter: 0, totalHeight: 0 };
  }
  const h = Number.isFinite(rowHeight) ? Math.max(1, rowHeight) : 1;
  const safeScroll = Number.isFinite(scrollTop) ? Math.max(0, scrollTop) : 0;
  const safeViewport = Number.isFinite(viewportHeight) ? Math.max(0, viewportHeight) : 0;
  const safeOverscan = Number.isFinite(overscan) ? Math.max(0, Math.floor(overscan)) : 0;
  const totalHeight = safeCount * h;
  const rawStart = Math.floor(safeScroll / h);
  const rawEnd = Math.ceil((safeScroll + safeViewport) / h);
  const start = Math.max(0, Math.min(safeCount, rawStart - safeOverscan));
  const end = Math.max(start, Math.min(safeCount, rawEnd + safeOverscan));
  return {
    start,
    end,
    offsetBefore: start * h,
    offsetAfter: (safeCount - end) * h,
    totalHeight,
  };
}

export function computeWindow(
  count: number,
  heightAt: (i: number) => number,
  scrollTop: number,
  viewportHeight: number,
  overscan: number,
): WindowResult {
  const safeCount = Number.isFinite(count) ? Math.floor(count) : 0;
  if (safeCount <= 0) {
    return { start: 0, end: 0, offsetBefore: 0, offsetAfter: 0, totalHeight: 0 };
  }
  const safeScroll = Number.isFinite(scrollTop) ? Math.max(0, scrollTop) : 0;
  const safeViewport = Number.isFinite(viewportHeight) ? Math.max(0, viewportHeight) : 0;
  const safeOverscan = Number.isFinite(overscan) ? Math.max(0, Math.floor(overscan)) : 0;
  const heights: number[] = new Array(safeCount);
  let totalHeight = 0;
  for (let i = 0; i < safeCount; i++) {
    const rawH = heightAt(i);
    heights[i] = Number.isFinite(rawH) ? Math.max(1, rawH) : 1;
    totalHeight += heights[i];
  }
  // First row whose bottom edge is below the viewport top.
  let start = 0;
  let acc = 0;
  while (start < safeCount && acc + heights[start] <= safeScroll) {
    acc += heights[start];
    start++;
  }
  // First row whose top edge is at or below the viewport bottom.
  let end = start;
  let accEnd = acc;
  const bottom = safeScroll + safeViewport;
  while (end < safeCount && accEnd < bottom) {
    accEnd += heights[end];
    end++;
  }
  const visStart = Math.max(0, start - safeOverscan);
  const visEnd = Math.min(safeCount, end + safeOverscan);
  let offsetBefore = 0;
  for (let i = 0; i < visStart; i++) offsetBefore += heights[i];
  let visibleHeight = 0;
  for (let i = visStart; i < visEnd; i++) visibleHeight += heights[i];
  return {
    start: visStart,
    end: visEnd,
    offsetBefore,
    offsetAfter: totalHeight - offsetBefore - visibleHeight,
    totalHeight,
  };
}
