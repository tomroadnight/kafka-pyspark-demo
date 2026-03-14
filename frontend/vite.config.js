import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import { VitePWA } from "vite-plugin-pwa";

export default defineConfig({
  plugins: [
    react(),
    VitePWA({
      registerType: "autoUpdate",
      includeAssets: ["icons/icon-192.png", "icons/icon-512.png"],
      manifest: {
        name: "Pi via Kafka + Spark",
        short_name: "PiSpark",
        description: "Compute pi via Kafka + PySpark with realtime updates",
        display: "standalone",
        start_url: "/",
      },
      workbox: {
        navigateFallback: "/index.html"
      }
    })
  ]
});
