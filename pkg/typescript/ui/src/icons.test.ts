// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
// @vitest-environment node

import { existsSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { createCanvas, loadImage } from "@napi-rs/canvas";
import { main, parseIcons, writeIcons } from "./icons.js";

const drawing = (name: string) => readFileSync(fileURLToPath(new URL(`./brand/${name}.svg`, import.meta.url)), "utf8");
let out = "";

beforeEach(() => {
  out = mkdtempSync(join(tmpdir(), "icons-"));
});

afterEach(() => {
  rmSync(out, { recursive: true, force: true });
});

async function corner(file: string, size: number): Promise<number[]> {
  const canvas = createCanvas(size, size);
  const context = canvas.getContext("2d");
  context.drawImage(await loadImage(readFileSync(join(out, file))), 0, 0);
  return [...context.getImageData(0, 0, 1, 1).data];
}

describe("parseIcons", () => {
  it.each([
    ["an unknown drawing", [{ file: "a.png", drawing: "fox", size: 16 }], /fox/],
    ["a png without a size", [{ file: "a.png", drawing: "tab" }], /a\.png/],
    ["a size that is not a whole positive number", [{ file: "a.png", drawing: "tab", size: 0 }], /a\.png/],
    ["an ico without images", [{ file: "a.ico", images: [] }], /a\.ico/],
    ["an unknown file type", [{ file: "a.gif", drawing: "tab", size: 16 }], /a\.gif/],
    ["a path outside the folder", [{ file: "../a.png", drawing: "tab", size: 16 }], /\.\.\/a\.png/],
    ["the same file twice", [{ file: "a.svg", drawing: "tab" }, { file: "a.svg", drawing: "hero" }], /a\.svg/],
    ["an empty list", [], /no icons/i],
  ])("refuses %s and names it", (_, icons, message) => {
    // A mistake in the list must stop the run; otherwise an app ships with a missing or wrong icon.
    expect(() => parseIcons(JSON.stringify(icons))).toThrow(message);
  });
});

describe("writeIcons", () => {
  it("writes a png in exactly the size asked for", async () => {
    await writeIcons([{ file: "favicon-48x48.png", drawing: "bird", size: 48 }], out);
    const image = await loadImage(readFileSync(join(out, "favicon-48x48.png")));
    expect([image.width, image.height]).toEqual([48, 48]);
  });

  it("copies an svg unchanged", async () => {
    // The drawing is the only source of the bird, so a rewritten svg could drift from it.
    await writeIcons([{ file: "favicon.svg", drawing: "tab" }], out);
    expect(readFileSync(join(out, "favicon.svg"), "utf8")).toBe(drawing("tab"));
  });

  it("square fills the corners, otherwise they stay clear", async () => {
    // Phones cut their own corners; a clear corner there shows up as a white edge.
    await writeIcons(
      [
        { file: "round.png", drawing: "hero", size: 180 },
        { file: "square.png", drawing: "hero", size: 180, square: 1 },
      ],
      out,
    );
    expect((await corner("round.png", 180))[3]).toBeLessThan(128);
    expect(await corner("square.png", 180)).toEqual([0x1b, 0x1d, 0x1e, 255]);
  });

  it("an ico holds every image, each readable at its own offset", async () => {
    // A wrong offset still opens in some viewers but shows an empty tab icon in browsers.
    await writeIcons([{ file: "favicon.ico", images: [{ drawing: "tab", size: 16 }, { drawing: "bird", size: 48 }] }], out);
    const ico = readFileSync(join(out, "favicon.ico"));
    expect([ico.readUInt16LE(0), ico.readUInt16LE(2), ico.readUInt16LE(4)]).toEqual([0, 1, 2]);
    for (const [index, size] of [16, 48].entries()) {
      const entry = 6 + index * 16;
      const offset = ico.readUInt32LE(entry + 12);
      const image = await loadImage(ico.subarray(offset, offset + ico.readUInt32LE(entry + 8)));
      expect([ico.readUInt8(entry), image.width, image.height]).toEqual([size, size, size]);
    }
  });

  it("creates the folder a file sits in", async () => {
    await writeIcons([{ file: "favicon/favicon.svg", drawing: "tab" }], out);
    expect(existsSync(join(out, "favicon/favicon.svg"))).toBe(true);
  });
});

describe("reifydb-icons", () => {
  it("reads the list and writes to the folder", async () => {
    const list = join(out, "icons.json");
    writeFileSync(list, JSON.stringify([{ file: "favicon-16x16.png", drawing: "tab", size: 16 }]));
    await main(["--out", join(out, "assets"), "--files", list]);
    expect(readdirSync(join(out, "assets"))).toEqual(["favicon-16x16.png"]);
  });

  it.each([[["--out", "x"]], [["--files", "x"]], [[]]])("stops with the usage when an option is missing: %j", async (args) => {
    // A default folder could overwrite files in the wrong app.
    await expect(main(args)).rejects.toThrow(/--out .* --files /);
  });
});
