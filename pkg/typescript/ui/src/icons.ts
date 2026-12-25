// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

export type Drawing = "hero" | "bird" | "tab";

export interface PngIcon {
  file: string;
  drawing: Drawing;
  size: number;
  square?: number;
}

export interface SvgIcon {
  file: string;
  drawing: Drawing;
  square?: number;
}

export interface IcoIcon {
  file: string;
  images: { drawing: Drawing; size: number }[];
}

export type Icon = PngIcon | SvgIcon | IcoIcon;

const DRAWINGS: readonly unknown[] = ["hero", "bird", "tab"];
const GROUND = "#1b1d1e";
const MAX_ICO_SIZE = 256;
const USAGE = "usage: reifydb-icons --out <folder> --files <icons.json>";

function checkDrawing(file: string, drawing: unknown) {
  if (!DRAWINGS.includes(drawing)) throw new Error(`${file}: unknown drawing ${String(drawing)}`);
}

function checkSize(file: string, size: unknown, max = Infinity) {
  if (!Number.isInteger(size) || (size as number) < 1 || (size as number) > max) throw new Error(`${file}: size ${String(size)} is not allowed`);
}

function checkIcon(icon: Record<string, unknown>) {
  const file = icon.file;
  if (typeof file !== "string" || file === "") throw new Error("an icon has no file");
  if (file.startsWith("/") || file.split(/[\\/]/).includes("..")) throw new Error(`${file}: must stay inside the folder`);
  if (file.endsWith(".ico")) {
    if (!Array.isArray(icon.images) || icon.images.length === 0) throw new Error(`${file}: needs images`);
    for (const image of icon.images as Record<string, unknown>[]) {
      checkDrawing(file, image.drawing);
      checkSize(file, image.size, MAX_ICO_SIZE);
    }
    return;
  }
  if (!file.endsWith(".png") && !file.endsWith(".svg")) throw new Error(`${file}: only png, svg and ico files can be written`);
  checkDrawing(file, icon.drawing);
  if (file.endsWith(".png")) checkSize(file, icon.size);
  if (icon.square !== undefined && !(typeof icon.square === "number" && icon.square > 0)) throw new Error(`${file}: square must be a positive number`);
}

export function parseIcons(json: string): Icon[] {
  const icons: unknown = JSON.parse(json);
  if (!Array.isArray(icons) || icons.length === 0) throw new Error("no icons in the list");
  const seen = new Set<string>();
  for (const icon of icons) {
    checkIcon(icon);
    if (seen.has(icon.file)) throw new Error(`${icon.file}: listed twice`);
    seen.add(icon.file);
  }
  return icons;
}

function drawingSource(drawing: Drawing, square?: number): string {
  const source = readFileSync(fileURLToPath(new URL(`../src/brand/${drawing}.svg`, import.meta.url)), "utf8");
  if (square === undefined) return source;
  const parts = source.match(/^(<svg[^>]*>)([\s\S]*)<\/svg>\s*$/);
  const tile = parts?.[2].match(/<rect[^>]*\/>/);
  if (!parts || !tile) throw new Error(`${drawing}: the drawing has no ground to fill`);
  return (
    `${parts[1]}<rect width="64" height="64" fill="${GROUND}"/>` +
    `<g transform="translate(32 32) scale(${square}) translate(-32 -32)">${parts[2].replace(tile[0], "")}</g></svg>\n`
  );
}

async function png(drawing: Drawing, size: number, square?: number): Promise<Buffer> {
  const { createCanvas, loadImage } = await import("@napi-rs/canvas");
  const canvas = createCanvas(size, size);
  const source = drawingSource(drawing, square).replace("<svg ", `<svg width="${size}" height="${size}" `);
  canvas.getContext("2d").drawImage(await loadImage(Buffer.from(source)), 0, 0, size, size);
  return canvas.toBuffer("image/png");
}

async function ico(entries: IcoIcon["images"]): Promise<Buffer> {
  const images = await Promise.all(entries.map(async ({ drawing, size }) => ({ size, data: await png(drawing, size) })));
  const header = Buffer.alloc(6 + images.length * 16);
  header.writeUInt16LE(1, 2);
  header.writeUInt16LE(images.length, 4);
  let offset = header.length;
  images.forEach(({ size, data }, index) => {
    const entry = 6 + index * 16;
    header.writeUInt8(size % MAX_ICO_SIZE, entry);
    header.writeUInt8(size % MAX_ICO_SIZE, entry + 1);
    header.writeUInt16LE(1, entry + 4);
    header.writeUInt16LE(32, entry + 6);
    header.writeUInt32LE(data.length, entry + 8);
    header.writeUInt32LE(offset, entry + 12);
    offset += data.length;
  });
  return Buffer.concat([header, ...images.map(({ data }) => data)]);
}

async function render(icon: Icon): Promise<Buffer | string> {
  if ("images" in icon) return ico(icon.images);
  if ("size" in icon && icon.file.endsWith(".png")) return png(icon.drawing, icon.size, icon.square);
  return drawingSource(icon.drawing, icon.square);
}

export async function writeIcons(icons: Icon[], outDir: string): Promise<string[]> {
  const rendered = await Promise.all(icons.map(async (icon) => ({ file: join(outDir, icon.file), data: await render(icon) })));
  for (const { file, data } of rendered) {
    mkdirSync(dirname(file), { recursive: true });
    writeFileSync(file, data);
  }
  return rendered.map(({ file }) => file);
}

export async function main(args: string[]): Promise<void> {
  const { values } = parseArgs({ args, options: { out: { type: "string" }, files: { type: "string" } } });
  if (!values.out || !values.files) throw new Error(USAGE);
  const written = await writeIcons(parseIcons(readFileSync(values.files, "utf8")), resolve(values.out));
  for (const file of written) console.log(file);
}
