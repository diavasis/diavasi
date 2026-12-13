var token = "";

function applyTheme(dark) {
  document.documentElement.classList.toggle("dark", dark);
  var button = document.getElementById("theme");
  if (!button) {
    return;
  }
  button.textContent = dark ? "Light" : "Dark";
  button.setAttribute("aria-pressed", dark ? "true" : "false");
}

applyTheme(window.matchMedia("(prefers-color-scheme: dark)").matches);

function fragmentFor(path) {
  var rest = (path || "").replace(/^\/console\/?/, "");
  if (!rest || rest === "console") {
    rest = "overview";
  }
  var search = window.location.search || "";
  return "/console/fragments/" + rest + search;
}

function note(message) {
  var box = document.getElementById("console-errors");
  if (!box) {
    return;
  }
  box.textContent = box.textContent + message + "\n";
}

function applyTimes(root) {
  var nodes = (root || document).querySelectorAll(".when");
  for (var i = 0; i < nodes.length; i++) {
    var ms = Number(nodes[i].getAttribute("data-ms"));
    if (!ms) {
      continue;
    }
    var date = new Date(ms);
    nodes[i].textContent = date.toLocaleString();
    nodes[i].setAttribute("title", date.toISOString());
  }
}

function syncPath() {
  document.body.setAttribute("data-path", window.location.pathname);
}

function loadConsole(path) {
  history.pushState({}, "", path);
  syncPath();
  window.htmx.ajax("GET", fragmentFor(window.location.pathname), { target: "#content" });
}

function poll() {
  var page = document.querySelector("#content .page");
  if (!page || !window.htmx) {
    return;
  }
  var paused = document.getElementById("pause").checked;
  var seconds = Number(document.getElementById("interval").value);
  if (!seconds || seconds < 5) {
    seconds = 5;
  }
  var stop = paused || document.visibilityState === "hidden" || !token;
  if (stop) {
    page.removeAttribute("hx-trigger");
  } else {
    page.setAttribute("hx-trigger", "every " + seconds + "s");
  }
  window.htmx.process(page);
}

function boot() {
applyTheme(document.documentElement.classList.contains("dark"));

document.body.addEventListener("htmx:configRequest", function (event) {
  if (token) {
    event.detail.headers.Authorization = "Bearer " + token;
  }
});

document.body.addEventListener("htmx:beforeSwap", function (event) {
  if (event.detail.xhr && event.detail.xhr.status === 401) {
    event.detail.shouldSwap = true;
  }
});

document.body.addEventListener("htmx:afterSwap", function (event) {
  applyTimes(event.detail.target);
  var form = document.getElementById("token-form");
  var rejected = document.getElementById("token-rejected");
  if (rejected) {
    token = "";
    if (form) {
      form.removeAttribute("hidden");
    }
  } else if (token && form) {
    form.setAttribute("hidden", "");
  }
  syncPath();
  poll();
});

document.getElementById("token-form").addEventListener("submit", function (event) {
  event.preventDefault();
  var input = document.getElementById("token");
  token = input.value;
  input.value = "";
  window.htmx.ajax("GET", fragmentFor(document.body.getAttribute("data-path")), {
    target: "#content"
  });
});

document.getElementById("interval").addEventListener("change", poll);
document.getElementById("pause").addEventListener("change", poll);
document.getElementById("theme").addEventListener("click", function () {
  applyTheme(!document.documentElement.classList.contains("dark"));
});
document.addEventListener("visibilitychange", poll);
document.body.addEventListener("htmx:pushedIntoHistory", syncPath);
document.body.addEventListener("htmx:replacedInHistory", syncPath);
window.addEventListener("popstate", function () {
  syncPath();
  if (window.htmx) {
    window.htmx.ajax("GET", fragmentFor(location.pathname + location.search), {
      target: "#content"
    });
  }
});

document.addEventListener("submit", function (event) {
  var form = event.target;
  if (!form || !form.getAttribute) {
    return;
  }
  var id = form.getAttribute("id");
  if (id !== "group-filter" && id !== "overview-filter") {
    return;
  }
  event.preventDefault();
  var input = form.querySelector("input[name=q]");
  var q = input ? input.value : "";
  var path = "/console/groups";
  if (q) {
    path += "?q=" + encodeURIComponent(q);
  }
  loadConsole(path);
});

document.addEventListener("click", function (event) {
  var button = event.target.closest ? event.target.closest(".copy") : null;
  if (!button) {
    return;
  }
  var code = button.parentNode.querySelector(".cli");
  if (code && navigator.clipboard) {
    navigator.clipboard.writeText(code.textContent);
    button.setAttribute("data-copied", "1");
    window.setTimeout(function () {
      button.removeAttribute("data-copied");
    }, 1200);
  }
});

window.addEventListener("error", function (event) {
  note(String(event.message));
});
window.addEventListener("unhandledrejection", function (event) {
  note(String(event.reason));
});
document.addEventListener("securitypolicyviolation", function (event) {
  note(String(event.violatedDirective));
});
}

if (document.readyState === "loading") {
  document.addEventListener("DOMContentLoaded", boot);
} else {
  boot();
}
