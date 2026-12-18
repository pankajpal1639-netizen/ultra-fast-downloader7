const { app, BrowserWindow } = require("electron");
const { start } = require("../server");
let server;
async function createWindow() {
  server = await start(0, "127.0.0.1");
  const port = server.address().port;
  const win = new BrowserWindow({
    width: 1120, height: 780, minWidth: 760, minHeight: 600,
    title: "Ultra Fast Downloader",
    webPreferences: { contextIsolation: true, nodeIntegration: false }
  });
  await win.loadURL(`http://127.0.0.1:${port}`);
}
app.whenReady().then(createWindow);
app.on("window-all-closed", () => { if (server) server.close(); if (process.platform !== "darwin") app.quit(); });
