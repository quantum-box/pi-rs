export function createGatewayFetch(options: {fetchImpl: typeof fetch; origin: string; getProvider?: () => string; getToken: () => string; getOpenAIKey?: () => string; getOpenAIModel?: () => string; getLocalModel?: () => string; getBrowserModel?: () => string; onError: (message: string) => void; onProgress?: (progress: number) => void; onDelta?: (delta: string) => void}): typeof fetch;
export const OPENAI_IMAGE_TYPES: readonly string[];
export function openAIImageUrl(image: {mimeType: string; data: string}): string | undefined;
