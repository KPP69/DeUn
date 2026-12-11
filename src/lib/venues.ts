/**
 * The one venue display-name map for the whole app (F4.3). Every
 * table, dropdown and toast reads names through here (via the venue
 * store, which overrides the backend schema names with this map on
 * load) — never a second per-page map.
 */
export const VENUE_DISPLAY_NAMES: Record<string, string> = {
  hyperliquid: "Hyperliquid",
  entropy: "Entropy",
  lighter: "Lighter",
  lighter_robinhood: "RH Lighter",
  arcus: "Arcus",
  ondoperps: "Ondo Perps",
};
