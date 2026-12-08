// QuickStatements 3 takes V1 commands in the `v1` query parameter and shows
// them as a preview batch. It does not edit Structured Data on Commons yet, so
// those batches still go to QuickStatements 2 (issue #218).
var QUICKSTATEMENTS_3_URL = "https://qs-dev.toolforge.org/batch/new?v1=";
var QUICKSTATEMENTS_2_URL = "https://quickstatements.toolforge.org/api.php";
// QS3 rejects URLs longer than ~14 kB; stay safely below that. Larger batches
// fall back to QS2, which accepts commands as a POST body.
var MAX_QS3_URL_LENGTH = 12000;

function useQuickStatements3() {
  return autolist_wiki_server == "www.wikidata.org";
}

// The page title from a wikilink href. A malformed percent escape must not
// abort command generation (which used to make "Start QS" do nothing).
function decodePageTitle(href) {
  var path = (href || "").replace(/^.+?\/wiki\//, "");
  try {
    return decodeURIComponent(path);
  } catch (e) {
    return path;
  }
}

// The language for a CREATE label, from a wiki dbname such as "ruwikisource",
// "enwiki" or "commonswiki". Returns null when there is no usable language.
function labelLanguage(wiki) {
  var m = wiki.match(
    /^(.*?)(wiktionary|wikibooks|wikinews|wikiquote|wikisource|wikiversity|wikivoyage|wikimedia|wiki)$/,
  );
  if (m === null || m[1] === "") return null;
  return m[1] === "commons" ? interface_language : m[1];
}

function AutoList(callback) {
  this.setupCommands = function () {
    var me = this;
    me.commands_todo = [];
    var rows = $("#al_commands").val().split("\n");
    $("#main_table input.qcb").each(function () {
      var o = $(this);
      if (!o.is(":checked")) return;
      var tr = $(o.parents("tr").get(0));
      var q = o.attr("q");

      if (me.mode == "creator") {
        var cmd = { q: q, mode: "create" };
        var a = tr.find("a.pagelink").first();
        if (a.length === 0) return;
        cmd.page = decodePageTitle(a.attr("href"));
        me.commands_todo.push(cmd);
      }

      $.each(rows, function (k, row) {
        let cmd = { q: q };
        let m = row.match(/^\s*D(\S+):(.+)$/i);
        if (m != null) {
          cmd.mode = "desc";
          cmd.language = m[1];
          cmd.value = m[2].replace(/^"(.+?)"$/, "$1");
        } else {
          m = row.match(/^\s*-(P\d+)/i);
          if (m == null) {
            m = row.match(/^\s*(P\d+)\s*:\s*(Q\d+)\s*$/i);
            if (m != null) {
              cmd.mode = "add";
              cmd.prop = m[1];
              cmd.value = m[2];
            } else return;
          } else {
            // Delete property
            cmd.mode = "delete";
            cmd.prop = m[1];
            m = row.match(/^\s*-(P\d+)\s*:\s*(Q\d+)/i);
            if (m != null) cmd.value = m[2];
          }
        }
        me.commands_todo.push(cmd);
      });
    });
  };

  this.initializeAutoListBox = function () {
    var me = this;
    var h = "";
    var p = getUrlVars();
    if (me.mode == "creator") {
      h += "<div class='autolist_subbox'><div tt='al_creator_mode'></div>";
      // The `mul` (multiple languages) label is used for every language
      // without a label of its own. Off by default, since not every wiki
      // wants it (issue #178).
      h +=
        "<label><input type='checkbox' id='al_add_mul_label' /> Add a <code>mul</code> (default) label</label>";
      h += "</div>";
    }
    h += "<div class='autolist_subbox'>";
    h +=
      "<button id='al_do_check_all' class='btn btn-outline-secondary btn-sm' tt='al_all' style='width:100%'></button><br/>";
    h +=
      "<button id='al_do_check_none' class='btn btn-outline-secondary btn-sm' tt='al_none' style='width:100%'></button><br/>";
    h +=
      "<button id='al_do_check_toggle' class='btn btn-outline-secondary btn-sm' tt='al_toggle' style='width:100%'></button><br/>";
    h += "</div>";
    h += "<div class='autolist_subbox'>";
    h +=
      "<textarea id='al_commands' tt_placeholder='al_commands_ph' rows=3 style='padding:2px;width:200px'>" +
      (p.statementlist || "") +
      "</textarea><br/>";
    h +=
      "<button id='al_start_qs' class='btn btn-outline-success btn-sm' tt='al_start_qs'></button>";
    h +=
      "<form style='display:none' id='qs_form' action='" +
      QUICKSTATEMENTS_2_URL +
      "' method='post' target='_blank'>";
    h += "<input type='hidden' name='action' value='import' />";
    h += "<input type='hidden' name='format' value='v1' />";
    h += "<input type='hidden' name='temporary' value='1' />";
    h += "<input type='hidden' name='openpage' value='1' />";
    h +=
      "<input type='hidden' name='site' value='" +
      (autolist_wiki_server == "commons.wikimedia.org"
        ? "commons"
        : "wikidata") +
      "' />";
    h +=
      "<textarea type='hidden' id='qs_commands' name='data'></textarea><button name='yup'></button></form>";
    h += "</div>";
    $("#autolist_box").html(h);
    tt.updateInterface($("#autolist_box"));

    if (typeof p.al_commands != "undefined") {
      $("#al_commands").val(p.al_commands);
      me.commandsHaveChanged();
    }

    me.setInterfaceLanguage(interface_language);

    $("#al_start_qs").click(function (e) {
      e.preventDefault();
      me.setupCommands();
      let want_qs3 = useQuickStatements3();
      // Resolving statement IDs below is asynchronous, which can outlast the
      // click's user activation and make a later window.open() get blocked.
      // Open the tab now; QS2 keeps using a hidden form submit.
      let qs3_window = want_qs3 ? window.open("", "_blank") : null;
      if (qs3_window) qs3_window.opener = null;
      me.expandStatementDeletes().then(function (ok) {
        if (!ok) {
          if (qs3_window) qs3_window.close();
          return;
        }
        let qs_commands = [];
        let entity_letter =
          autolist_wiki_server == "www.wikidata.org" ? "Q" : "M";
        $.each(me.commands_todo, function (dummy, cmd) {
          let qs = "";
          if (cmd.mode == "create") {
            qs = "CREATE";
            qs += "||LAST|S" + output_wiki + '|"' + cmd.page + '"';
            let the_label = $.trim(
              cmd.page.replace(/_/g, " ").replace(/\s*\(.+?\)\s*/, " "),
            ).replace(/^\S+:/, "");
            let lang = labelLanguage(output_wiki);
            if (lang !== null) {
              qs += "||LAST|L" + lang + '|"' + the_label + '"';
            }
            if ($("#al_add_mul_label").prop("checked") && the_label !== "") {
              qs += "||LAST|Lmul|" + '"' + the_label + '"';
            }
          } else if (cmd.mode == "desc") {
            qs = "LAST|D" + cmd.language + '|"' + cmd.value + '"';
          } else if (
            cmd.mode == "delete" &&
            typeof cmd.value == "undefined"
          ) {
            // Removing *all* statements of a property needs one command per
            // statement (QuickStatements has no property-wide removal). The
            // statement IDs were resolved by expandStatementDeletes().
            $.each(cmd.statement_ids || [], function (dummy, id) {
              qs_commands.push("-STATEMENT|" + id);
            });
            return;
          } else {
            if (cmd.mode == "delete") qs = "-";
            if (/^create_item_/.test(cmd.q)) qs += "LAST";
            else qs += entity_letter + cmd.q;
            qs += "|" + cmd.prop;
            if (typeof cmd.value != "undefined") qs += "|" + cmd.value;
          }

          qs_commands.push(qs);
        });
        let s = qs_commands.join("||");
        if (want_qs3) {
          let qs3_url = QUICKSTATEMENTS_3_URL + encodeURIComponent(s);
          if (qs3_window && qs3_url.length <= MAX_QS3_URL_LENGTH) {
            qs3_window.location.href = qs3_url;
            return;
          }
          if (qs3_window) qs3_window.close();
          alert(
            qs3_url.length > MAX_QS3_URL_LENGTH
              ? "This batch is too large to pass to QuickStatements 3 via URL, so QuickStatements 2 will be used instead."
              : "Could not open a new tab for QuickStatements 3, so QuickStatements 2 will be used instead.",
          );
        }
        $("#qs_commands").val(s);
        $("#qs_form").submit();
      });
    });

    $("#al_do_check_all").click(function (e) {
      e.preventDefault();
      $("#main_table input.qcb").prop("checked", true);
    });

    $("#al_do_check_none").click(function (e) {
      e.preventDefault();
      $("#main_table input.qcb").prop("checked", false);
    });

    $("#al_do_check_toggle").click(function (e) {
      e.preventDefault();
      $("#main_table input.qcb").each(function () {
        var o = $(this);
        o.prop("checked", !o.prop("checked"));
      });
    });

    $("#al_commands").keyup(function () {
      me.commandsHaveChanged();
    });
  };

  // QuickStatements can only remove a statement when its value (or statement
  // ID) is given. `-P31` in the box means "remove every P31", so resolve the
  // claims of each selected item and attach their statement IDs (issue #189).
  this.expandStatementDeletes = function () {
    var me = this;
    var needs = {};
    $.each(me.commands_todo, function (dummy, cmd) {
      if (cmd.mode != "delete" || typeof cmd.value != "undefined") return;
      if (/^create_item_/.test(cmd.q)) return; // nothing exists yet
      (needs[cmd.q] = needs[cmd.q] || []).push(cmd);
    });
    var ids = Object.keys(needs);
    if (ids.length === 0) return Promise.resolve(true);

    var is_wikidata = autolist_wiki_server == "www.wikidata.org";
    var entity_prefix = is_wikidata ? "Q" : "M";
    var api = is_wikidata
      ? "https://www.wikidata.org/w/api.php"
      : "https://commons.wikimedia.org/w/api.php";

    var batches = [];
    for (var i = 0; i < ids.length; i += 50) batches.push(ids.slice(i, i + 50));

    return batches.reduce(function (promise, batch) {
      return promise.then(function (ok) {
        if (!ok) return false;
        var url =
          api +
          "?action=wbgetentities&format=json&origin=*&props=claims&ids=" +
          encodeURIComponent(
            batch
              .map(function (q) {
                return entity_prefix + q;
              })
              .join("|"),
          );
        return fetch(url)
          .then(function (r) {
            if (!r.ok) throw new Error("HTTP " + r.status);
            return r.json();
          })
          .then(function (d) {
            var entities = (d && d.entities) || {};
            batch.forEach(function (q) {
              var claims =
                ((entities[entity_prefix + q] || {}).claims || {});
              needs[q].forEach(function (cmd) {
                cmd.statement_ids = (claims[cmd.prop.toUpperCase()] || [])
                  .map(function (claim) {
                    return claim.id;
                  })
                  .filter(function (id) {
                    return typeof id == "string" && id !== "";
                  });
              });
            });
            return true;
          })
          .catch(function (e) {
            alert(
              "Could not look up the statements to remove: " +
                (e && e.message ? e.message : e),
            );
            return false;
          });
      });
    }, Promise.resolve(true));
  };

  this.commandsHaveChanged = function () {
    $('#main_form input[name="al_commands"]').remove();
    $("#main_form").append("<input type='hidden' name='al_commands' />");
    var v = $("#al_commands").val();
    $('#main_form input[name="al_commands"]').val(v);
    $("#permalink a").each(function () {
      var a = $(this);
      var href = a.attr("href");
      href = href.replace(/&al_commands=[^&]+/, "");
      href += "&al_commands=" + encodeURIComponent(v);
      href = href.replace(/&{2,}/, "&");
      a.attr({ href: href });
    });
  };

  this.setInterfaceLanguage = function (l) {
    tt.setLanguage(l);
  };

  this.addCheckLinks = function () {
    var me = this;
    if (me.mode != "creator") return;
    $("#main_table tbody tr").each(function () {
      var tr = $(this);
      var a = tr.find("a.pagelink").first();
      if (a.length === 0) return;
      var td = a.closest("td");
      var page = (a.attr("href") || "")
        .replace(/^.+?\/wiki\//, "")
        .replace(/_/, " ");
      td.append(
        " <span class='pull-xs-right smaller'>[<a tt='check_wd' target='_blank'></a>]</span>",
      );
      tt.updateInterface(td);
      td.find('a[tt="check_wd"]').attr({
        href:
          "https://wikidata-todo.toolforge.org/duplicity.php?wiki=" +
          output_wiki +
          "&norand=1&page=" +
          page,
      });
    });
  };

  var me = this;
  if (
    $("#autolist_box").length === 0 ||
    $("#main_table input.qcb").length === 0
  ) {
    // Don't bother
    if (typeof callback != "undefined") callback();
    return;
  }

  $(document).ready(function () {
    me.mode = $("#autolist_box").attr("mode");
    me.commands_todo = [];
    me.addCheckLinks();
    me.initializeAutoListBox();
  });
}
