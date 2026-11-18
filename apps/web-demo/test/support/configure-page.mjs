export async function configurePage(page, baseUrl, config) {
  const pageLoadAttempts = 3;
  let lastError;
  for (let attempt = 1; attempt <= pageLoadAttempts; attempt += 1) {
    await navigateToTestPage(page, baseUrl);
    try {
      // The module normally registers this immediately. Keep the final
      // attempt longer for a genuinely slow public deployment, while letting
      // an initial namespace network-change retry quickly.
      await page.waitForFunction(
        () => typeof window.MOQCAST_TEST?.setConfig === "function",
        undefined,
        { timeout: attempt === pageLoadAttempts ? 15_000 : 3_000 },
      );
      await page.evaluate((patch) => window.MOQCAST_TEST.setConfig(patch), config);
      return;
    } catch (error) {
      lastError = error;
      if (attempt < pageLoadAttempts) {
        await new Promise((resolve) => setTimeout(resolve, attempt * 1_000));
      }
    }
  }
  throw new Error(
    "页面测试接口 MOQCAST_TEST.setConfig 未就绪；" +
    `原始错误：${String(lastError)}`,
  );
}

async function navigateToTestPage(page, baseUrl) {
  const navigationAttempts = 3;
  let lastError;
  for (let attempt = 1; attempt <= navigationAttempts; attempt += 1) {
    try {
      // `networkidle` is unnecessary for the test hook and can turn Chromium's
      // initial network-namespace change notification into a failed navigation.
      await page.goto(baseUrl, { waitUntil: "domcontentloaded" });
      return;
    } catch (error) {
      lastError = error;
      const networkChanged = String(error).includes("ERR_NETWORK_CHANGED");
      if (!networkChanged || attempt === navigationAttempts) break;
      await new Promise((resolve) => setTimeout(resolve, attempt * 1_000));
    }
  }
  throw lastError;
}
