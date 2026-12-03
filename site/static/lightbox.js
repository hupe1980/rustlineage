// Screenshots open in place: click one (or focus it and press Enter) to see it full size; Esc, a
// click or the close button returns. Without JavaScript the link opens the image itself.
(function () {
  "use strict";

  var links = document.querySelectorAll(".shot > a");
  if (!links.length || typeof HTMLDialogElement === "undefined") return;

  var dialog = document.createElement("dialog");
  dialog.className = "lightbox";
  dialog.setAttribute("aria-label", "Screenshot");
  dialog.innerHTML =
    '<button class="lightbox__close" type="button" aria-label="Close">×</button>' +
    '<figure><img alt=""><figcaption></figcaption></figure>';
  document.body.appendChild(dialog);
  var img = dialog.querySelector("img");
  var caption = dialog.querySelector("figcaption");

  // The variant the page shows: the dark one when the page is dark.
  function source(link) {
    var dark = document.documentElement.getAttribute("data-theme") === "dark" ||
      (document.documentElement.getAttribute("data-theme") !== "light" &&
        window.matchMedia("(prefers-color-scheme: dark)").matches);
    var variant = link.querySelector("source");
    return dark && variant ? variant.getAttribute("srcset") : link.getAttribute("href");
  }

  links.forEach(function (link) {
    link.addEventListener("click", function (event) {
      if (event.metaKey || event.ctrlKey || event.shiftKey || event.button !== 0) return;
      event.preventDefault();
      var shown = link.querySelector("img");
      var text = link.parentNode.querySelector("figcaption");
      img.src = source(link);
      img.alt = shown ? shown.alt : "";
      caption.textContent = text ? text.textContent : "";
      caption.hidden = !text;
      dialog.showModal();
    });
  });

  dialog.addEventListener("click", function () { dialog.close(); });
  dialog.addEventListener("close", function () { img.removeAttribute("src"); });
})();
