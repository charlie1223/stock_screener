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


// 觀察池：篩選與排序都在瀏覽器裡做，不重新載入。值來自每張卡片的 data-*（1 成立、0 不成立、空字串資料不足）
const poolForm = document.getElementById("pool-controls");
const poolList = document.getElementById("pool-list");
if (poolForm && poolList) {
  const cards = Array.from(poolList.querySelectorAll("article[data-i]"));
  const poolCount = document.getElementById("pool-count");
  const field = (name) => poolForm.elements.namedItem(name);
  const numberOf = (card, key) => (card.dataset[key] === "" ? null : Number(card.dataset[key]));
  const applyPool = () => {
    const wanted = ["near", "pos", "burst", "market"].map((key) => [key, field(key).value]);
    let shown = 0;
    cards.forEach((card) => {
      const visible = (!field("onlynew").checked || card.dataset.new === "1")
        && (!field("onlyok").checked || card.dataset.ok === "1")
        && wanted.every(([key, value]) => value === "" || card.dataset[key] === value);
      card.hidden = !visible;
      if (visible) shown += 1;
    });
    const [key, direction] = field("sort").value.split(":");
    cards
      .slice()
      .sort((a, b) => compareValues(numberOf(a, key), numberOf(b, key), Number(direction))
        || numberOf(a, "i") - numberOf(b, "i"))
      .forEach((card) => poolList.appendChild(card));
    if (poolCount) poolCount.textContent = `顯示 ${shown}／${cards.length} 檔`;
  };
  poolForm.addEventListener("change", applyPool);
  poolForm.addEventListener("submit", (submitted) => submitted.preventDefault());
  applyPool();
}
