// 台股選股紀錄的網頁程式。只用瀏覽器原生語法、不依賴任何程式庫；
// 沒有 JavaScript 時所有內容照樣全部顯示（伺服端輸出的 HTML 不藏任何區塊）。
"use strict";

// 缺值（null 或 NaN）一律排在最後；數字比大小，其他用中文排序。direction：1 由小到大、-1 由大到小
const compareValues = (a, b, direction) => {
  const aMissing = a === null || Number.isNaN(a);
  const bMissing = b === null || Number.isNaN(b);
  if (aMissing || bMissing) return aMissing === bMissing ? 0 : (aMissing ? 1 : -1);
  if (typeof a === "number" && typeof b === "number") return (a - b) * direction;
  return String(a).localeCompare(String(b), "zh-Hant") * direction;
};

// 分頁：[data-tabs] 裡的按鈕 data-tab="區塊 id"，按下時只顯示那一塊；一開始顯示第一塊
document.querySelectorAll("[data-tabs]").forEach((box) => {
  const buttons = Array.from(box.querySelectorAll("[data-tab]"));
  const show = (id) => buttons.forEach((button) => {
    const selected = button.dataset.tab === id;
    button.setAttribute("aria-selected", String(selected));
    const panel = document.getElementById(button.dataset.tab);
    if (panel) panel.hidden = !selected;
  });
  buttons.forEach((button) => button.addEventListener("click", () => show(button.dataset.tab)));
  if (buttons.length > 0) show(buttons[0].dataset.tab);
});


// 表格排序：點 th[data-sort]（num 或 text）依那一欄排序，再點一次反過來；排序值在每格的 data-v，空字串是缺值
document.querySelectorAll("table[data-sortable]").forEach((table) => {
  const body = table.tBodies[0];
  const heads = Array.from(table.querySelectorAll("th[data-sort]"));
  heads.forEach((head, column) => {
    head.addEventListener("click", () => {
      const direction = head.dataset.dir === "1" ? -1 : 1;
      heads.forEach((other) => {
        delete other.dataset.dir;
        other.removeAttribute("aria-sort");
      });
      head.dataset.dir = String(direction);
      head.setAttribute("aria-sort", direction === 1 ? "ascending" : "descending");
      const numeric = head.dataset.sort === "num";
      const valueOf = (row) => {
        const raw = row.cells[column].dataset.v;
        if (raw === "") return null;
        return numeric ? Number(raw) : raw;
      };
      Array.from(body.rows)
        .sort((a, b) => compareValues(valueOf(a), valueOf(b), direction))
        .forEach((row) => body.appendChild(row));
    });
  });
});
