import { type CongestionPolicy } from "./types";
import { GENERATED_CONGESTION_POLICY } from "./generated/defaults";

// Generated from the Rust default; kept as a client-facing named export.
export const DEFAULT_CONGESTION_POLICY: CongestionPolicy =
  GENERATED_CONGESTION_POLICY;
