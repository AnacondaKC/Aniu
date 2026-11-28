import type { LucideIcon } from "lucide-react";

import { Button } from "@/components/ui/button";
import { Card, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { cn } from "@/lib/utils";

type SettingsTab = {
  id: string;
  label: string;
  icon: LucideIcon;
};

/**
 * Left tab rail plus the panel card used by every settings surface.
 * `children` renders inside the card, below its header.
 */
export function SettingsTabShell({
  sectionLabel,
  navLabel,
  idPrefix,
  panelId,
  tabs,
  activeTab,
  onTabSelect,
  title,
  description,
  children,
}: {
  sectionLabel: string;
  navLabel: string;
  /** Prefixes tab ids as `${idPrefix}-tab-${tabId}`. */
  idPrefix: string;
  panelId: string;
  tabs: readonly SettingsTab[];
  activeTab: string;
  onTabSelect: (id: string) => void;
  title: string;
  description: string;
  children: React.ReactNode;
}) {
  const activeTabItem = tabs.find((tab) => tab.id === activeTab) ?? tabs[0];
  const ActiveIcon = activeTabItem?.icon;

  return (
    <section className="h-full min-h-0 overflow-hidden" aria-label={sectionLabel}>
      <div className="grid h-full min-h-0 gap-4 xl:grid-cols-[11rem_minmax(0,1fr)] xl:gap-12">
        <aside className="top-0 h-fit xl:sticky">
          <nav className="space-y-1 p-1" aria-label={navLabel} role="tablist">
            {tabs.map((tab) => {
              const selected = tab.id === activeTab;
              const Icon = tab.icon;

              return (
                <Button
                  key={tab.id}
                  id={`${idPrefix}-tab-${tab.id}`}
                  type="button"
                  role="tab"
                  aria-selected={selected}
                  aria-controls={panelId}
                  variant="ghost"
                  className={cn(
                    "text-sidebar-foreground hover:bg-sidebar-accent hover:text-sidebar-accent-foreground active:bg-sidebar-accent active:text-sidebar-accent-foreground h-9 w-full justify-start gap-2 rounded-md px-3",
                    selected && "bg-sidebar-accent text-sidebar-accent-foreground",
                  )}
                  onClick={() => onTabSelect(tab.id)}
                >
                  <Icon className="size-4 shrink-0" />
                  <span>{tab.label}</span>
                </Button>
              );
            })}
          </nav>
        </aside>

        <Card
          id={panelId}
          role="tabpanel"
          aria-labelledby={`${idPrefix}-tab-${activeTab}`}
          className="h-full min-h-0 gap-2 overflow-hidden py-4"
        >
          <CardHeader className="bg-background flex-none !gap-1.5 border-b !pb-1">
            <div className="flex items-start gap-3">
              <div key={activeTab} className="text-primary pt-0.5">
                {ActiveIcon ? <ActiveIcon className="size-5" /> : null}
              </div>
              <div key={`${activeTab}-text`} className="min-w-0">
                <CardTitle>{title}</CardTitle>
                <CardDescription className="mt-1">{description}</CardDescription>
              </div>
            </div>
          </CardHeader>
          {children}
        </Card>
      </div>
    </section>
  );
}
