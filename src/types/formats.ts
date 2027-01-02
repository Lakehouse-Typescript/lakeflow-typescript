const formats = ['native', 'json', 'protojson', 'sql', 'avro'] as const;
export type Format = (typeof formats)[number];

export function checkFormat(format: Format) {
  if (!formats.includes(format)) {
    throw new TypeError('Unknown record format');
  }
}
