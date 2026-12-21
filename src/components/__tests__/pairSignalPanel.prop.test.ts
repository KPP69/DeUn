import fc from "fast-check";
import { describe, expect, it } from "vitest";
import { fmtFeePair, fmtFixed, fmtSig, fmtSignedUsd } from "../../lib/format";
import {
  fmtFixed as rotFmtFixed,
  fmtPct1,
  fmtPrec,
  fmtSignedUsd as rotFmtSignedUsd,
} from "../strategy/rotation/RotationSignalView";

const BANNED_SUBSTRINGS = ["NaN", "Infinity", "-$0.00", "null", "undefined"];

const weirdNumberArb = fc.oneof(
  fc.double({ noNaN: false, noDefaultInfinity: false }),
  fc.constantFrom(
    Number.NaN,
    Number.POSITIVE_INFINITY,
    Number.NEGATIVE_INFINITY,
    -0,
    -0.001,
    -0.004,
    0,
    null as unknown as number,
    undefined as unknown as number,
  ),
);

describe("PairSignalPanel / RotationSignalView formatting safety (P1-9)", () => {
  it("never throws and never emits NaN/Infinity/-$0.00/null across arbitrary numeric inputs", () => {
    fc.assert(
      fc.property(weirdNumberArb, fc.integer({ min: 0, max: 4 }), (val, digits) => {
        const outputs = [
          fmtFixed(val, digits),
          fmtFixed(val, digits, "%", true),
          fmtSignedUsd(val),
          fmtSig(val, 4),
          fmtFeePair(val, val),
          rotFmtFixed(val, digits, " bps"),
          rotFmtSignedUsd(val, 2),
          fmtPct1(val),
          fmtPrec(val, 4),
        ];
        for (const out of outputs) {
          expect(typeof out).toBe("string");
          for (const banned of BANNED_SUBSTRINGS) {
            expect(out, `output ${out} contained banned token ${banned}`).not.toContain(banned);
          }
          expect(out, `output ${out} must not be negative zero`).not.toMatch(/^-\$?0(?:\.0+)?(?:%| bps)?$/);
        }
      }),
    );
  });
});
