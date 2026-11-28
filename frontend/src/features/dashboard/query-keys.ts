export const accountKeys = {
  all: ["account"] as const,
  dashboard: () => [...accountKeys.all, "dashboard"] as const,
};

export const marketKeys = {
  indices: ["market", "indices"] as const,
  details: ["market", "details"] as const,
};
