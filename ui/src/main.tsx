import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import "./index.css";
import App, { firstPage } from "./App.tsx";
import "@/lib/keep-place";
import { connect } from "@/lib/live";

connect();
void firstPage().then(() =>
  createRoot(document.getElementById("root")!).render(
    <StrictMode>
      <App />
    </StrictMode>,
  ),
);
