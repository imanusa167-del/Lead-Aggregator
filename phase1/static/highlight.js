/*
 * Подсветка совпадений в результатах поиска.
 *
 * Чистые функции без DOM: их же гоняет Node-проверка tools/check_highlight.mjs.
 * Термины берутся из поискового запроса: целиком (для exact-фраз, email,
 * телефонов) и по отдельным токенам (буквы/цифры, CJK посимвольно), как
 * токенизирует backend. Телефоны дополнительно ищутся по потоку цифр,
 * чтобы запрос "88462029090" подсветил "8 (846) 202-90-90".
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) {
    module.exports = factory();
  } else {
    root.LAHighlight = factory();
  }
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";

  function isCjk(ch) {
    return /[぀-ヿ㐀-䶿一-鿿가-힯豈-﫿]/.test(ch);
  }

  function tokenize(value) {
    var tokens = [];
    var current = [];
    var lower = String(value).toLowerCase();
    function flush() {
      if (current.length) {
        tokens.push(current.join(""));
        current = [];
      }
    }
    Array.prototype.forEach.call(lower, function (ch) {
      if (/[\p{L}\p{N}\p{M}]/u.test(ch)) {
        if (isCjk(ch)) {
          flush();
          tokens.push(ch);
        } else {
          current.push(ch);
        }
      } else {
        flush();
      }
    });
    flush();
    return tokens;
  }

  function queryTerms(query) {
    var terms = [];
    var seen = {};
    function push(term) {
      term = String(term || "").toLowerCase().replace(/\*+$/, "");
      if (term.length < 2 && !(term.length === 1 && isCjk(term))) return;
      if (!seen[term]) {
        seen[term] = true;
        terms.push(term);
      }
    }
    var trimmed = String(query || "").trim();
    push(trimmed);
    tokenize(trimmed).forEach(push);
    return terms;
  }

  function findRanges(text, terms) {
    var lower = String(text).toLowerCase();
    var ranges = [];
    terms.forEach(function (term) {
      var from = 0;
      while (true) {
        var at = lower.indexOf(term, from);
        if (at === -1) break;
        ranges.push([at, at + term.length]);
        from = at + term.length;
      }
      var digits = term.replace(/\D/g, "");
      if (digits.length >= 5 && digits.length >= term.length * 0.8) {
        var digitPos = [];
        for (var i = 0; i < lower.length; i++) {
          if (/\d/.test(lower[i])) digitPos.push(i);
        }
        var stream = digitPos.map(function (p) { return lower[p]; }).join("");
        var dFrom = 0;
        while (true) {
          var dAt = stream.indexOf(digits, dFrom);
          if (dAt === -1) break;
          var first = digitPos[dAt];
          var last = digitPos[dAt + digits.length - 1];
          ranges.push([first, last + 1]);
          dFrom = dAt + 1;
        }
      }
    });
    ranges.sort(function (a, b) { return a[0] - b[0] || b[1] - a[1]; });
    var merged = [];
    ranges.forEach(function (r) {
      var last = merged[merged.length - 1];
      if (last && r[0] <= last[1]) {
        last[1] = Math.max(last[1], r[1]);
      } else {
        merged.push([r[0], r[1]]);
      }
    });
    return merged;
  }

  function escapeHtml(s) {
    return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) {
      return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
    });
  }

  function highlightHtml(text, terms) {
    var value = String(text == null ? "" : text);
    if (!terms || !terms.length) return escapeHtml(value);
    var ranges = findRanges(value, terms);
    if (!ranges.length) return escapeHtml(value);
    var out = "";
    var pos = 0;
    ranges.forEach(function (r) {
      out += escapeHtml(value.slice(pos, r[0]));
      out += '<mark class="hit">' + escapeHtml(value.slice(r[0], r[1])) + "</mark>";
      pos = r[1];
    });
    out += escapeHtml(value.slice(pos));
    return out;
  }

  return {
    tokenize: tokenize,
    queryTerms: queryTerms,
    findRanges: findRanges,
    highlightHtml: highlightHtml,
  };
});
