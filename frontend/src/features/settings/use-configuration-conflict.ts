import { useState } from "react";
import { toast } from "sonner";

import { getErrorMessage } from "@/lib/format";
import { isApiConflictError, type ApiConflictError } from "@/lib/openapi-client";

type ReloadResult = { isError: boolean; data?: unknown };

/**
 * Shared "server changed under us" handling for configuration writes: keep the
 * local draft, surface the conflict dialog, and reload the server version on
 * demand. `onReloaded` runs only after the refetch actually produced data.
 */
export function useConfigurationConflict({
  refetch,
  onReloaded,
}: {
  refetch: () => Promise<ReloadResult>;
  onReloaded?: () => void;
}) {
  const [conflict, setConflict] = useState<ApiConflictError | null>(null);
  const [needsReload, setNeedsReload] = useState(false);

  const reportWriteError = (error: unknown) => {
    if (isApiConflictError(error)) {
      setConflict(error);
      setNeedsReload(true);
      return;
    }
    toast.error(getErrorMessage(error));
  };

  const reloadServerConfiguration = async () => {
    const result = await refetch();
    if (result.isError || result.data === undefined) return;
    setNeedsReload(false);
    setConflict(null);
    onReloaded?.();
  };

  const dismissConflict = () => setConflict(null);

  return { conflict, needsReload, reportWriteError, reloadServerConfiguration, dismissConflict };
}
