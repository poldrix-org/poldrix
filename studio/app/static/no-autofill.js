// The browser's memory of what was typed in fields of the same name ("name", "description") offers old semantic model
// names when making a domain, and the like: Studio's fields are each their own, so that memory is off, also in parts
// htmx loads later. A field that sets autocomplete itself (passwords) keeps it.
(() => {
  const off = (root) => root.querySelectorAll?.("input:not([autocomplete]):not([type=hidden]):not([type=checkbox]):not([type=radio]):not([type=file]), textarea:not([autocomplete])")
    .forEach((el) => el.setAttribute("autocomplete", "off"));
  off(document);
  document.addEventListener("htmx:afterSwap", (e) => off(e.target));
  document.addEventListener("htmx:oobAfterSwap", (e) => off(e.target));
})();
