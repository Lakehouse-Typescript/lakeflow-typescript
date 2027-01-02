import assert from 'node:assert/strict';
import { decode, toImageData } from 'ffmpeg-typescript';
import { Image as Magick } from 'imagemagick-typescript';
import cv from 'opencv-typescript';
import { Image as Skia } from 'skia-typescript';

const readingOrder = (a, b) => a.y - b.y || a.x - b.x;

export function prepare(size) {
  // Prefer an exact area with a 1:1 to 2:1 aspect ratio, then pad the last row.
  let width = Math.floor(Math.sqrt(2 * size));
  while (width > Math.ceil(Math.sqrt(size)) && size % width !== 0) {
    width--;
  }
  const height = Math.ceil(size / width);
  const data = new Uint8ClampedArray(width * height * 4);
  for (let y = 0; y < height; y++) {
    for (let x = 0; x < width; x++) {
      data.set([x % 81, y % 65, (x + y) % 94, 255], 4 * (y * width + x));
    }
  }
  const w = Math.min(width - 2, 13);
  const h = Math.min(height - 2, 9);
  const expectedBoxes = [];
  for (let y = 1; y + h < height; y += h + 5) {
    for (let x = 1; x + w < width; x += w + 7) {
      for (let dy = 0; dy < h; dy++) {
        for (let dx = 0; dx < w; dx++) {
          data.set([240, 217, 184, 255], 4 * ((y + dy) * width + x + dx));
        }
      }
      expectedBoxes.push({ x: height - y - h, y: x, width: h, height: w });
    }
  }
  expectedBoxes.sort(readingOrder);
  const rotated = new Uint8ClampedArray(data.length);
  for (let y = 0; y < height; y++) {
    for (let x = 0; x < width; x++) {
      const source = 4 * (y * width + x);
      const target = 4 * (x * height + height - 1 - y);
      for (let c = 0; c < 4; c++) {
        rotated[target + c] = data[source + c];
      }
    }
  }

  return {
    units: width * height,
    async run({ stage }) {
      const png = await stage('encode camera PNG', () =>
        Skia.fromImageData({ width, height, data }).encodeToBytes(),
      );
      const frame = await stage('decode camera PNG', () => toImageData(decode(png).video));
      const matrix = await stage('orient camera frame', () =>
        cv.rotate(cv.fromImageData(frame), cv.ROTATE_90_CLOCKWISE),
      );
      const boxes = await stage('locate bright regions', () => {
        const gray = cv.cvtColor(matrix, cv.COLOR_BGRA2GRAY);
        const { dst } = cv.threshold(gray, 128, 255, cv.THRESH_BINARY);
        const { contours } = cv.findContours(dst, cv.RETR_EXTERNAL);
        return contours.map((contour) => cv.boundingRect(contour));
      });
      const output = await stage('archive oriented PNG', () =>
        Magick.fromImageData(cv.toImageData(matrix)).encode('png'),
      );
      const image = await stage('reopen archive', () => toImageData(decode(output).video));
      return { image, boxes, pngBytes: output.byteLength };
    },

    verify({ image, boxes, pngBytes }) {
      assert.equal(image.width, height);
      assert.equal(image.height, width);
      assert.equal(image.data.length, rotated.length);
      assert.equal(boxes.length, expectedBoxes.length);
      assert.deepEqual(boxes.toSorted(readingOrder), expectedBoxes);
      for (let i = 0; i < rotated.length; i++) {
        if (image.data[i] !== rotated[i]) {
          assert.fail(`RGBA byte ${i} expected ${rotated[i]}, got ${image.data[i]}`);
        }
      }
      return { width, height, pixels: width * height, boxes: boxes.length, pngBytes };
    },
  };
}
