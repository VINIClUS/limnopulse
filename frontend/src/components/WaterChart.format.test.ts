import fc from "fast-check";
import { describe, expect, it } from "vitest";
import { formatNumber } from "./WaterChart";

const PT_BR_ONE_DECIMAL = /^-?\d{1,3}(\.\d{3})*,\d$/;
const readings = fc.double({ min: -1e12, max: 1e12, noNaN: true });
const parse = (text: string) =>
  Number(text.replaceAll(".", "").replace(",", "."));

describe("formatNumber", () => {
  it("writes pt-BR digit groups and exactly one decimal", () => {
    fc.assert(
      fc.property(readings, (value) => {
        expect(formatNumber(value)).toMatch(PT_BR_ONE_DECIMAL);
      }),
    );
  });

  it("rounds to the nearest tenth", () => {
    fc.assert(
      fc.property(readings, (value) => {
        const error = Math.abs(parse(formatNumber(value)) - value);
        expect(error).toBeLessThanOrEqual(0.05 + Math.abs(value) * 1e-12);
      }),
    );
  });

  it("never reorders two readings", () => {
    fc.assert(
      fc.property(readings, readings, (first, second) => {
        const [low, high] = first <= second ? [first, second] : [second, first];
        expect(parse(formatNumber(low))).toBeLessThanOrEqual(
          parse(formatNumber(high)),
        );
      }),
    );
  });

  it("groups whole numbers like their decimal digits", () => {
    fc.assert(
      fc.property(fc.maxSafeInteger(), (value) => {
        const grouped = Math.abs(value)
          .toString()
          .replace(/\B(?=(\d{3})+(?!\d))/g, ".");
        expect(formatNumber(value)).toBe(`${value < 0 ? "-" : ""}${grouped},0`);
      }),
    );
  });

  it("shows a dash for a missing reading", () => {
    fc.assert(
      fc.property(fc.constantFrom(null, undefined), (value) => {
        expect(formatNumber(value)).toBe("—");
      }),
    );
  });
});
