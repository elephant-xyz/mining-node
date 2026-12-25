const IPV4 =
  /\b(?:(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\b/g;

/** Strip what must never leave the machine: tokens, credentials, other IPs, home paths. */
export function redact(text: string, ownIp?: string) {
  return text
    .replace(
      /\b(gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b/g,
      "[token]",
    )
    .replace(
      /\b(authorization|proxy-authorization|cookie|set-cookie)\b(["']?\s*[:=]\s*)[^\n]*/gi,
      "$1$2[redacted]",
    )
    .replace(/\bBearer\s+[A-Za-z0-9._~+/=-]+/gi, "Bearer [redacted]")
    .replace(
      /\b([A-Za-z0-9_-]*(?:token|secret|password|passwd|api_?key|access_?key|private_?key|credential)[A-Za-z0-9_-]*)(["']?\s*[=:]\s*|\s+)(?:"[^"\n]*"|'[^'\n]*'|[^\s&,;]+)/gi,
      "$1$2[redacted]",
    )
    .replace(/([a-z][a-z0-9+.-]*:\/\/)[^\s/:@]+:[^\s/@]+@/gi, "$1[redacted]@")
    .replace(
      /([?&](?:token|key|sig|signature|access_token|api_?key|password|X-Amz-[A-Za-z-]+)=)[^&\s"']+/gi,
      "$1[redacted]",
    )
    .replace(/AGE-SECRET-KEY-[0-9A-Z]+/g, "[redacted]")
    .replace(/\/(?:Users|home)\/[^/\s"']+/g, "~")
    .replace(IPV4, (ip) =>
      ip === ownIp || ip.startsWith("127.") ? ip : "[ip]",
    );
}
