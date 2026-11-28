import { useState } from "react";

import {
  isRunningStatus,
  stepLiveText,
} from "@/features/runs/components/run-workbench/process-model";
import { StreamingContent } from "@/features/runs/components/run-workbench/streaming";
import type { TraceStage, TraceStep } from "@/lib/api-types";

const REPORT_TOGGLE_CLASS =
  "text-muted-foreground hover:text-muted-foreground inline-flex items-center gap-1 py-0 text-[9px] leading-[18px] font-normal transition-colors";

/** Markdown report for one stage, collapsed until the user opens it. */
export function StageReport({
  stage,
  steps,
  liveStepDeltaByStepId,
  isLive,
}: {
  stage: TraceStage;
  steps: TraceStep[];
  liveStepDeltaByStepId: Record<string, string>;
  isLive: boolean;
}) {
  const [expanded, setExpanded] = useState(false);

  if (steps.length === 0) return null;

  const blocks = steps.map((step) => {
    const text = stepLiveText(stage, step, liveStepDeltaByStepId);
    const streaming = isLive && isRunningStatus(step.status);
    return { step, text, streaming };
  });
  const anyContent = blocks.some((block) => block.text.trim() || block.streaming);
  if (!anyContent) return null;

  const toggleExpanded = () => setExpanded((value) => !value);

  return (
    <div className="mt-0 space-y-1.5">
      {blocks.map(({ step, text, streaming }) => (
        <ReportBlock
          key={step.step_id}
          body={text || (streaming ? "" : "当前还没有最终结论。")}
          streaming={streaming}
          expanded={expanded}
          onToggleExpanded={toggleExpanded}
        />
      ))}
    </div>
  );
}

function ReportBlock({
  body,
  streaming,
  expanded,
  onToggleExpanded,
}: {
  body: string;
  streaming: boolean;
  expanded: boolean;
  onToggleExpanded: () => void;
}) {
  if (!expanded) {
    return (
      <button type="button" onClick={onToggleExpanded} className={REPORT_TOGGLE_CLASS}>
        阶段报告
        <span className="text-muted-foreground">展开 ↓</span>
      </button>
    );
  }

  return (
    <div>
      <button type="button" onClick={onToggleExpanded} className={`${REPORT_TOGGLE_CLASS} mb-0.5`}>
        阶段报告
        <span className="text-muted-foreground">收起 ↑</span>
      </button>
      <StreamingContent content={body} streaming={streaming} variant="process" />
    </div>
  );
}
