import { getErrorMessage } from "@/lib/format";

/**
 * Shown above last-known-good data when a background refetch failed.
 * `error` is omitted by surfaces that only report the failure itself.
 */
export function StaleDataNotice({ resource, error }: { resource: string; error?: unknown }) {
  return (
    <div
      role="alert"
      className="rounded-md border border-amber-500/40 bg-amber-500/10 px-4 py-3 text-sm text-amber-800"
    >
      {`正在显示上次成功加载的${resource}；后台刷新失败${error === undefined ? "。" : `：${getErrorMessage(error)}`}`}
    </div>
  );
}
