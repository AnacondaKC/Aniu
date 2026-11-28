/**
 * App-facing API types bridged from the generated OpenAPI schema, plus the
 * few payload shapes the UI sends in a narrower form than the schema allows.
 */
import type { components } from "@/generated/api-schema";

type Schemas = components["schemas"];

export type ModelProtocol = Schemas["ModelProtocol"];
export type RunSummary = Schemas["RunSummaryResponse"];
export type RunDetail = Schemas["RunDetailResponse"];
export type ModelProfile = Schemas["ModelProfileResponse"];
export type ModelCatalogItem = Schemas["ModelCatalogItemResponse"];
export type ModelsDevModel = Schemas["ModelsDevModelResponse"];
export type StrategySchedule = Schemas["StrategyScheduleResponse"];
export type StageSettings = Schemas["StageSettingsResponse"];
export type UpdateSettingsPayload = Omit<Schemas["UpdateSettingsRequest"], "stage_settings"> & {
  stage_settings?: StageSettings[];
};
export type StockApiSettings = Schemas["StockApiSettingsResponse"];
export type StockApiLogToolSource = Schemas["StockApiCallLogResponse"]["tool_source"];
export type StockApiPublicProvider = Schemas["PublicStockToolResponse"]["providers"][number];
export type StockApiProvider = Schemas["TraceStockApiCallResponse"]["provider"];
export type CreateSchedulePayload = Schemas["CreateScheduleRequest"];
export type UpdateSchedulePayload = Schemas["UpdateScheduleRequest"];
export type CreateModelChannelPayload = Schemas["CreateModelChannelWithModelsRequest"];
export type UpdateModelChannelPayload = Schemas["UpdateModelChannelWithModelsRequest"];
export type ModelCatalogFetchPayload = Schemas["FetchModelCatalogRequest"];
export type SelectedModelPayload = Schemas["SelectedModelRequest"];
export type ModelProfilePayload = Omit<
  Schemas["CreateModelChannelWithModelsRequest"],
  "selected_models"
>;
export type TraceStageKey = Schemas["TraceStageResponse"]["key"];
export type TraceToolSource = Schemas["TraceToolCallResponse"]["source"];
export type TraceStockApiCall = Schemas["TraceStockApiCallResponse"];
export type TraceStep = Schemas["TraceStepResponse"];
export type TraceStage = Schemas["TraceStageResponse"];
export type MemoryActivity = Schemas["MemoryActivityResponse"];
export type MemoryItem = Schemas["MemoryItemResponse"];
export type MemoryOverview = Schemas["MemoryOverviewResponse"];
export type MemoryDream = Schemas["MemoryDreamResponse"];
export type MemoryDreamList = Schemas["MemoryDreamListResponse"];
export type MemoryDreamDetail = Schemas["MemoryDreamDetailResponse"];
