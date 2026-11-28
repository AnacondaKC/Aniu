import { useState } from "react";

import { CardContent } from "@/components/ui/card";
import { SettingsTabShell } from "@/features/settings/components/settings-tab-shell";
import { MxSettingsPage } from "@/features/settings/components/mx-settings-section";
import { ModelChannelsSettingsPage } from "@/features/settings/model-channels-settings-page";
import { TradingSchedulesPage } from "@/features/settings/schedules-page";
import { mainSettingsNavigationItems, type MainSettingsTabId } from "@/lib/navigation";

const MAIN_SETTINGS_TABS = mainSettingsNavigationItems.map((item) => ({
  id: item.id,
  label: item.title,
  icon: item.icon,
}));

export function MainSettingsLayout() {
  const [activeTab, setActiveTab] = useState<MainSettingsTabId>("mx");
  const activeItem = mainSettingsNavigationItems.find((item) => item.id === activeTab)!;
  const activeContent = {
    mx: <MxSettingsPage />,
    "channels-models": <ModelChannelsSettingsPage />,
    "trading-schedule": <TradingSchedulesPage />,
  }[activeTab];

  return (
    <SettingsTabShell
      sectionLabel="主要设置内容"
      navLabel="主要设置导航"
      idPrefix="main-settings"
      panelId="main-settings-panel"
      tabs={MAIN_SETTINGS_TABS}
      activeTab={activeTab}
      onTabSelect={(id) => setActiveTab(id as MainSettingsTabId)}
      title={activeItem.title}
      description={activeItem.description}
    >
      <CardContent className="min-h-0 flex-1 overflow-y-auto pt-2 pb-6">
        <div key={activeTab}>{activeContent}</div>
      </CardContent>
    </SettingsTabShell>
  );
}
