// Проверка подсветки совпадений: node tools/check_highlight.mjs
import assert from "node:assert/strict";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const hl = require("../phase1/static/highlight.js");

// 1. Кейс со скриншота: "алекс" подсвечивается в "АЛЕКС-НН, ООО".
assert.equal(
  hl.highlightHtml("АЛЕКС-НН, ООО", hl.queryTerms("алекс")),
  '<mark class="hit">АЛЕКС</mark>-НН, ООО',
);

// 2. Многословный запрос: фраза подсвечивается целиком, токен — отдельно.
assert.equal(
  hl.highlightHtml("Иванов Иван Петрович", hl.queryTerms("иван петрович")),
  '<mark class="hit">Иван</mark>ов <mark class="hit">Иван Петрович</mark>',
);

// 3. Телефон: запрос цифрами подсвечивает форматированный номер целиком.
const phone = hl.highlightHtml("8 (846) 2029090, 8 (960) 8289405", hl.queryTerms("88462029090"));
assert.equal(
  phone,
  '<mark class="hit">8 (846) 2029090</mark>, 8 (960) 8289405',
);

// 4. Email подсвечивается целиком, регистр неважен.
assert.equal(
  hl.highlightHtml("Alex-Ohran@yandex.ru", hl.queryTerms("alex-ohran@yandex.ru")),
  '<mark class="hit">Alex-Ohran@yandex.ru</mark>',
);

// 5. Год и ИНН как точные термины.
assert.equal(
  hl.highlightHtml("5258104388", hl.queryTerms("5258104388")),
  '<mark class="hit">5258104388</mark>',
);
assert.equal(
  hl.highlightHtml("30.08.2012", hl.queryTerms("2012")),
  '30.08.<mark class="hit">2012</mark>',
);

// 6. Префиксный запрос: звёздочка срезается, подсвечивается префикс.
assert.equal(
  hl.highlightHtml("Тимур Васильевич", hl.queryTerms("тим*")),
  '<mark class="hit">Тим</mark>ур Васильевич',
);

// 7. HTML в данных экранируется и не ломает разметку.
assert.equal(
  hl.highlightHtml('<b>алекс</b>', hl.queryTerms("алекс")),
  '&lt;b&gt;<mark class="hit">алекс</mark>&lt;/b&gt;',
);

// 8. Односимвольные мусорные термины не подсвечиваются, CJK иероглиф — да.
assert.equal(hl.highlightHtml("а 1 б", hl.queryTerms("а")), "а 1 б");
assert.equal(
  hl.highlightHtml("Café 東京", hl.queryTerms("東京")),
  'Café <mark class="hit">東京</mark>',
);

// 9. Нет терминов — просто экранированный текст.
assert.equal(hl.highlightHtml("abc", []), "abc");

console.log("highlight checks: PASS");
