import { ChevronLeftIcon, ChevronRightIcon } from "lucide-react";

import { Button } from "@/components/ui/button";
import { cn } from "@/lib/utils";

/** Prev/next pager shown under a paged list or table. */
export function PaginationFooter({
  page,
  totalPages,
  onPageChange,
  disabled = false,
  className,
}: {
  page: number;
  totalPages: number;
  onPageChange: (page: number) => void;
  /** Keeps the buttons inert while the current page is still loading. */
  disabled?: boolean;
  className?: string;
}) {
  return (
    <div
      className={cn(
        "border-border/60 flex items-center justify-between border-t px-1 py-2",
        className,
      )}
    >
      <p className="text-muted-foreground text-xs tabular-nums">
        第 {page.toLocaleString("zh-CN")} / {totalPages.toLocaleString("zh-CN")} 页
      </p>
      <div className="flex items-center gap-1">
        <Button
          type="button"
          variant="ghost"
          size="icon"
          title="上一页"
          aria-label="上一页"
          disabled={disabled || page <= 1}
          onClick={() => onPageChange(Math.max(1, page - 1))}
        >
          <ChevronLeftIcon className="size-4" />
        </Button>
        <Button
          type="button"
          variant="ghost"
          size="icon"
          title="下一页"
          aria-label="下一页"
          disabled={disabled || page >= totalPages}
          onClick={() => onPageChange(Math.min(totalPages, page + 1))}
        >
          <ChevronRightIcon className="size-4" />
        </Button>
      </div>
    </div>
  );
}
