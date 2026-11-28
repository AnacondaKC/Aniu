import { useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { toast } from "sonner";

import { createSchedule, listSchedules, updateSchedule } from "@/lib/api";
import { QueryErrorState, QueryLoadingState } from "@/components/query-state";
import { StaleDataNotice } from "@/components/stale-data-notice";
import { ConfigurationConflictDialog } from "@/features/settings/components/configuration-conflict-dialog";
import { ConfigurationReloadNotice } from "@/features/settings/components/configuration-reload-notice";
import {
  ScheduleSettingsCards,
  type ScheduleSubmission,
} from "@/features/settings/components/schedule-settings-cards";
import { scheduleKeys } from "@/features/settings/query-keys";
import { useConfigurationConflict } from "@/features/settings/use-configuration-conflict";

const SCHEDULES_QUERY_KEY = scheduleKeys.all;

/** Trading-window schedules: recurring pipeline runs during market hours. */
export function TradingSchedulesPage() {
  const queryClient = useQueryClient();
  const [reloadKey, setReloadKey] = useState(0);
  const schedulesQuery = useQuery({
    queryKey: SCHEDULES_QUERY_KEY,
    queryFn: listSchedules,
  });
  const schedulesReady = schedulesQuery.isSuccess && schedulesQuery.data !== undefined;
  const { conflict, needsReload, reportWriteError, reloadServerConfiguration, dismissConflict } =
    useConfigurationConflict({
      refetch: () => schedulesQuery.refetch(),
      onReloaded: () => setReloadKey((value) => value + 1),
    });

  const scheduleMutation = useMutation({
    mutationFn: (submission: ScheduleSubmission) =>
      submission.scheduleId === undefined
        ? createSchedule(submission.payload)
        : updateSchedule(submission.scheduleId, submission.payload),
    onSuccess: (schedule) => {
      queryClient.setQueryData<Awaited<ReturnType<typeof listSchedules>>>(
        SCHEDULES_QUERY_KEY,
        (schedules) => {
          const current = schedules ?? [];
          const index = current.findIndex((item) => item.schedule_id === schedule.schedule_id);
          if (index === -1) return [...current, schedule];
          return current.map((item) =>
            item.schedule_id === schedule.schedule_id ? schedule : item,
          );
        },
      );
      toast.success("调度计划已保存");
    },
    onError: reportWriteError,
  });

  return (
    <section className="flex flex-col gap-4" aria-label="交易任务内容">
      {schedulesQuery.isPending ? (
        <QueryLoadingState label="正在加载调度计划…" />
      ) : schedulesQuery.isError && !schedulesQuery.data ? (
        <QueryErrorState
          error={schedulesQuery.error}
          title="调度计划加载失败"
          onRetry={() => void schedulesQuery.refetch()}
        />
      ) : (
        <div className="flex flex-col gap-6">
          {schedulesQuery.isError ? <StaleDataNotice resource="调度计划" /> : null}
          <ConfigurationReloadNotice
            visible={needsReload && conflict === null}
            onReload={reloadServerConfiguration}
          />
          <ScheduleSettingsCards
            key={reloadKey}
            schedules={schedulesQuery.data ?? []}
            savePending={scheduleMutation.isPending}
            writeDisabled={needsReload || !schedulesReady}
            onSubmit={(submission) => scheduleMutation.mutateAsync(submission)}
          />
        </div>
      )}

      <ConfigurationConflictDialog
        conflict={conflict}
        onKeepLocal={dismissConflict}
        onReload={reloadServerConfiguration}
      />
    </section>
  );
}
