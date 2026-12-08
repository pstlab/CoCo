import { defineConfig } from "vite";

export default defineConfig({
  server: {
    proxy: {
      "/coco": {
        target: "http://localhost:3000",
        changeOrigin: true,
        ws: true,
        rewrite: (path) => path.replace(/^\/coco/, ""),
      },
    },
  },
});