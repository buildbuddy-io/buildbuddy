import Long from "long";
import { ChevronRight, Cloud } from "lucide-react";
import React from "react";
import SegmentedBar from "../../../app/components/chart/segmented_bar";
import { Link } from "../../../app/components/link/link";
import format from "../../../app/format/format";
import { CACHE_COLORS } from "../../../app/util/color";
import { cache_proxy } from "../../../proto/cache_proxy_ts_proto";
import { google as google_timestamp } from "../../../proto/timestamp_ts_proto";

interface Props {
  proxy: cache_proxy.CacheProxySummary;
  lastCheckInTime?: google_timestamp.protobuf.Timestamp | null;
  statistics?: cache_proxy.IStatistics | null;
  // The URL of this proxy's details page.
  href: string;
}

// toNumber accepts the int64-as-number-or-Long values that protobuf-ts
// produces and returns a plain number. Total cache counts could in theory
// exceed Number.MAX_SAFE_INTEGER, but for the purposes of a percentage
// readout that's fine.
export function toNumber(value: number | Long | null | undefined): number {
  if (value === null || value === undefined) return 0;
  if (typeof value === "number") return value;
  return value.toNumber();
}

export function hitRate(hits: number, misses: number): string {
  const total = hits + misses;
  if (total === 0) return "—";
  return format.percent(hits / total) + "%";
}

// A proxy is considered "fresh" (green) if its last heartbeat is no more
// than freshThresholdMs ago; otherwise it's grey. The server-side
// staleness threshold for removing a proxy from the registry entirely is
// much longer (10 minutes), so a grey card means "still around but the
// most recent heartbeat is stale-ish."
const freshThresholdMs = 60 * 1000;

function isFresh(t?: google_timestamp.protobuf.Timestamp | null): boolean {
  if (!t) return false;
  const ms = +(t.seconds || 0) * 1000 + +(t.nanos || 0) / 1_000_000;
  return Date.now() - ms < freshThresholdMs;
}

export default class CacheProxyCardComponent extends React.Component<Props> {
  render() {
    const fresh = isFresh(this.props.lastCheckInTime);
    const stats = this.props.statistics;
    return (
      <Link className={`card ${fresh ? "card-success" : "card-neutral"} cache-proxy-card-link`} href={this.props.href}>
        <Cloud />
        <div className="content">
          <div className="details">
            <div className="cache-proxy-section">
              <div className="cache-proxy-section-title">Hostname:</div>
              <div>{this.props.proxy.host}</div>
            </div>
            <div className="cache-proxy-section">
              <div className="cache-proxy-section-title">Proxy Instance ID:</div>
              <div>{this.props.proxy.proxyId}</div>
            </div>
            {this.props.proxy.proxyHostId && (
              <div className="cache-proxy-section">
                <div className="cache-proxy-section-title">Proxy Host ID:</div>
                <div>{this.props.proxy.proxyHostId}</div>
              </div>
            )}
            <div className="cache-proxy-section">
              <div className="cache-proxy-section-title">Version:</div>
              <div>{this.props.proxy.version}</div>
            </div>
            {this.props.proxy.startTime && (
              <div className="cache-proxy-section">
                <div className="cache-proxy-section-title">Uptime:</div>
                <div>{format.durationSince(this.props.proxy.startTime)}</div>
              </div>
            )}
            {this.props.lastCheckInTime && (
              <div className="cache-proxy-section">
                <div className="cache-proxy-section-title">Last Check-in:</div>
                <div>{format.relativeTimeSeconds(this.props.lastCheckInTime)}</div>
              </div>
            )}
            {toNumber(this.props.proxy.allocatedMemoryBytes) > 0 && (
              <div className="cache-proxy-section">
                <div className="cache-proxy-section-title">Allocated Memory:</div>
                <div>{format.bytes(toNumber(this.props.proxy.allocatedMemoryBytes))}</div>
              </div>
            )}
            {toNumber(this.props.proxy.allocatedCpuMillis) > 0 && (
              <div className="cache-proxy-section">
                <div className="cache-proxy-section-title">Allocated Milli CPU:</div>
                <div>{toNumber(this.props.proxy.allocatedCpuMillis)}</div>
              </div>
            )}
            {this.props.proxy.labels && Object.keys(this.props.proxy.labels).length > 0 && (
              <div className="cache-proxy-section">
                <div className="cache-proxy-section-title">Labels:</div>
                <CacheProxyLabels labels={this.props.proxy.labels} />
              </div>
            )}
            <div className="cache-proxy-section">
              <div className="cache-proxy-section-title">CAS Requests:</div>
              <div>
                <HitRateBar
                  hits={toNumber(stats?.casReadHits)}
                  misses={toNumber(stats?.casReadMisses)}
                  uncacheable={toNumber(stats?.casReadUncacheable)}
                  formatValue={format.count}
                />
              </div>
            </div>
            <div className="cache-proxy-section">
              <div className="cache-proxy-section-title">CAS Bytes:</div>
              <div>
                <HitRateBar
                  hits={toNumber(stats?.casReadHitBytes)}
                  misses={toNumber(stats?.casReadMissBytes)}
                  uncacheable={toNumber(stats?.casReadUncacheableBytes)}
                  formatValue={format.bytes}
                />
              </div>
            </div>
          </div>
        </div>
        <ChevronRight className="cache-proxy-card-chevron" />
      </Link>
    );
  }
}

// HitRateBar renders the hit rate next to a bar split into hits, misses and
// uncacheable reads.
function HitRateBar({
  hits,
  misses,
  uncacheable,
  formatValue,
}: {
  hits: number;
  misses: number;
  uncacheable: number;
  formatValue: (v: number) => string;
}) {
  const total = hits + misses + uncacheable;
  if (total === 0) return <>—</>;
  const segments = [
    { name: "hits", value: hits },
    { name: "misses", value: misses },
    { name: "uncacheable", value: uncacheable },
  ];
  return (
    <span className="cache-proxy-hit-rate">
      <span className="cache-proxy-hit-rate-value">{hitRate(hits, misses)}</span>
      <SegmentedBar
        className="cache-proxy-hit-rate-bar"
        data={segments}
        colorPicker={(name) => CACHE_COLORS[name as keyof typeof CACHE_COLORS]}
        valueFormatter={formatValue}
      />
    </span>
  );
}

export function CacheProxyLabels({ labels }: { labels: Record<string, string> }) {
  const sorted = Object.entries(labels).sort(([a], [b]) => a.localeCompare(b));
  return (
    <div className="cache-proxy-labels">
      {sorted.map(([k, v]) => (
        <span
          key={k}
          className="cache-proxy-label"
          style={{ "--label-hue": format.colorHashHue(k) } as React.CSSProperties}>
          <span className="cache-proxy-label-key">{k}</span>
          <span className="cache-proxy-label-value">{v}</span>
        </span>
      ))}
    </div>
  );
}

export function readWriteRatio(reads: number, writes: number): string {
  if (reads === 0 && writes === 0) return "—";
  if (writes === 0) return "∞:1";
  if (reads === 0) return "1:∞";
  if (reads >= writes) {
    const r = reads / writes;
    return `${r < 10 ? r.toFixed(1) : Math.round(r)}:1`;
  }
  const r = writes / reads;
  return `1:${r < 10 ? r.toFixed(1) : Math.round(r)}`;
}
