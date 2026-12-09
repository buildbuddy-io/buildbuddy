import React from "react";
import format from "../../format/format";

export interface Segment {
  name: string;
  value: number;
}

interface Props {
  data: Segment[];

  /** Returns a valid css color string (e.g., #ffff00) given a segment name. */
  colorPicker: (name: string) => string;

  /** Returns a human-readable string for a value, used in the tooltip. */
  valueFormatter?: (v: number) => string;

  className?: string;
}

/**
 * SegmentedBar renders a single thin bar divided into segments proportional
 * to their values. Hovering the bar shows each segment's value.
 */
export default function SegmentedBar({ data, colorPicker, valueFormatter = format.count, className }: Props) {
  const total = data.reduce((sum, s) => sum + s.value, 0);
  const tooltip = data.map((s) => `${valueFormatter(s.value)} ${s.name}`).join(", ");
  return (
    <span className={`segmented-bar ${className ?? ""}`} title={tooltip}>
      {total > 0 &&
        data.map(
          (s) =>
            s.value > 0 && (
              <span
                key={s.name}
                className="segmented-bar-segment"
                style={{ width: `${(s.value / total) * 100}%`, backgroundColor: colorPicker(s.name) }}
              />
            )
        )}
    </span>
  );
}
