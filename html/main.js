var tt = {}; // Translations from tools-static.wmflabs.org/tooltranslate/tt.js
var params = {};
var ores_data = {};
var default_params = {
	show_redirects: "both",
	show_soft_redirects: "both",
	show_disambiguation_pages: "both",
	talk_page_exists: "both",
	"edits[bots]": "both",
	"edits[anons]": "both",
	"edits[flagged]": "both",
	page_image: "any",
	ores_type: "any",
	ores_prediction: "any",
	combination: "subset",
	wpiu: "any",
	format: "html",
	sortby: "none",
	depth: "0",
	min_redlink_count: "1",
	wikidata_item: "no",
	output_compatability: "catscan",
	active_tab: "tab_categories",
	common_wiki: "auto",
	subpage_filter: "either",
	sparql_server: "wikidata",
	namespace_conversion: "keep",
	sortorder: "ascending",
};

var thumbnail_size = "300px";
var max_namespace_id = 0;
var namespaces_selected = [];
var namespaces_loading = false;
var last_namespaces = {};
var last_namespace_project = "";
var interface_language = "";
var INTERFACE_LANGUAGE_STORAGE_KEY = "petscan_interface_language";
var INTERFACE_LANGUAGE_PATTERN = /^[A-Za-z][A-Za-z0-9-]{1,11}$/;

function getStoredInterfaceLanguage() {
	var v = null;
	try {
		v = window.localStorage.getItem(INTERFACE_LANGUAGE_STORAGE_KEY);
	} catch (e) {
		v = null;
	}
	if (v === null) {
		var prefix = INTERFACE_LANGUAGE_STORAGE_KEY + "=";
		var parts = (document.cookie || "").split(";");
		for (var i = 0; i < parts.length; i++) {
			var c = parts[i].replace(/^\s+/, "");
			if (c.indexOf(prefix) === 0) {
				v = decodeURIComponent(c.substring(prefix.length));
				break;
			}
		}
	}
	if (v && INTERFACE_LANGUAGE_PATTERN.test(v)) return v;
	return null;
}

function saveInterfaceLanguage(l) {
	if (!l || !INTERFACE_LANGUAGE_PATTERN.test(l)) return;
	try {
		window.localStorage.setItem(INTERFACE_LANGUAGE_STORAGE_KEY, l);
	} catch (e) {
		// localStorage unavailable (private mode, disabled): fall through to cookie
	}
	try {
		var oneYear = 365 * 24 * 60 * 60;
		document.cookie =
			INTERFACE_LANGUAGE_STORAGE_KEY +
			"=" +
			encodeURIComponent(l) +
			"; max-age=" +
			oneYear +
			"; path=/; SameSite=Lax";
	} catch (e) {
		// ignore
	}
}

var load_thumbnails_ahead = 2; // 1 to not load ahead
$.fn.is_on_screen = function () {
	var win = $(window);
	var viewport = {
		top: win.scrollTop(),
		left: win.scrollLeft(),
	};
	viewport.right = viewport.left + win.width();
	viewport.bottom = viewport.top + win.height();

	var bounds = this.offset();
	bounds.right = bounds.left + this.outerWidth();
	bounds.bottom = bounds.top + this.outerHeight() * load_thumbnails_ahead;

	return !(
		viewport.right < bounds.left ||
		viewport.left > bounds.right ||
		viewport.bottom < bounds.top ||
		viewport.top > bounds.bottom
	);
};

function getUrlVars() {
	var vars = {};
	var params = $("#querystring").text();
	if (params == "")
		params = window.location.href.slice(window.location.href.indexOf("?") + 1);
	var hashes = params.split("&");
	if (hashes.length > 0 && hashes[0] == window.location.href) hashes.shift();
	$.each(hashes, function (i, j) {
		var hash = j.split("=");
		hash[1] += "";
		let value = decodeURIComponent(hash[1]);
		if (hash[0] != "language") value.replace(/_/g, " ");
		vars[decodeURIComponent(hash[0])] = value;
	});
	return vars;
}

function _t(k, alt_lang) {
	return tt.t(k, { lang: alt_lang });
}

function setPermalink() {
	var psid = 0;
	$('span[name="psid"]').each(function () {
		psid = $(this).text();
	});

	var q = $("#querystring").text();
	if (q == "") return;

	const params = new URLSearchParams(q);
	// Removing auto-run
	params.delete("doit");
	params.forEach(function (value, key) {
		// Removing empty parameters
		if (value === "") params.delete(key);
		// Removing default values
		if (Object.hasOwn(default_params, key) && value === default_params[key]) params.delete(key);
	});

	var url = "/?" + params;
	var h = _t("query_url");
	if (typeof h == "undefined") return;
	h = h.replace(/\$1/, url + "&doit=");
	h = h.replace(/\$2/, url);

	if (psid !== 0) {
		var psid_note = _t("psid_note").split("$1").join(psid); // ( /\$1/ , psid ) ;
		h += " ";
		h += psid_note;
		h +=
			" <span><a target='_blank' href='https://fist.toolforge.org/wdfist/index.html?psid=" +
			psid +
			"&no_images_only=1&remove_used=1&remove_multiple=1&prefilled=1'>";
		h += _t("psid_image_link");
		h += "</a>.</span>";
	}

	$("#permalink").html(h);
}

function applyParameters() {
	namespaces_selected = [];

	$.each(params, function (name, value) {
		var m = name.match(/^ns\[(\d+)\]$/);
		if (m != null) {
			namespaces_selected.push(m[1] * 1);
			return;
		}

		$(
			'input:radio[name="' +
			name +
			'"][value="' +
			value.replace(/"/g, "&quot;") +
			'"]',
		).prop("checked", true);

		$('input[type="hidden"][name="' + name + '"]').val(value);
		$('input[type="text"][name="' + name + '"]').val(value);
		$('input[type="number"][name="' + name + '"]').val(parseInt(value));
		$('textarea[name="' + name + '"]').val(value);

		if (value == "1" || value == "on")
			$('input[type="checkbox"][name="' + name + '"]').prop("checked", true);
	});

	if (
		params["doit"] != "" &&
		typeof params["referrer_url"] != "undefined" &&
		params["referrer_url"] != "" &&
		params["psid"] != ""
	) {
		var psid = 0;
		$('span[name="psid"]').each(function () {
			psid = $(this).text();
		});
		if (psid != 0) {
			let url = params["referrer_url"].replace("{PSID}", psid);
			let name = params["referrer_name"] || url;
			$("#referrer").attr({ href: url }).text(name);
			$("#referrer_box").show();
		}
	}

	function wait2load_ns() {
		if (namespaces_loading) {
			setTimeout(wait2load_ns, 100);
			return;
		}
		last_namespace_project = "";

		loadNamespaces();
	}
	wait2load_ns();

	// Permalink
	setPermalink();

	if (typeof params.active_tab != "undefined") {
		var tab = "#" + params.active_tab.replace(/ /g, "_"); //$('input[name="active_tab"]').val() ;
		$('#main_form ul.nav-tabs a[href="' + tab + '"]').click();
	}

	$("body").show();
}

function setInterfaceLanguage(l) {
	if (interface_language == l) return false;
	interface_language = l;
	saveInterfaceLanguage(l);

	function specialUpdates() {
		// Misc special updates
		$('a[tt="manual"]').attr({
			href: "https://meta.wikimedia.org/wiki/PetScan/" + l,
		});
		$("#query_length").text(
			_t("query_length").replace("$1", $("#query_length").attr("sec")),
		);
		$("#num_results").text(
			_t("num_results").replace("$1", $("#num_results").attr("num")),
		);

		// Permalink
		setPermalink();

		$("#permalink a").each(function () {
			var a = $(this);
			var h = a.attr("href");
			var h2 = h.replace(
				/\binterface_language=[^&]+/,
				"interface_language=" + l,
			);
			if (h == h2) h2 = h + "&interface_language=" + l;
			a.attr({ href: h2 });
		});
	}

	if (tt.language != l) {
		tt.setLanguage(l, function () {
			specialUpdates();
		});
	} else {
		specialUpdates();
	}

	return false;
}

function loadInterface(init_lang, callback) {
	loadNamespaces(function () {
		setInterfaceLanguage(init_lang);

		$('input[name="language"]').keyup(function () {
			loadNamespaces();
		});
		$('input[name="project"]').keyup(function () {
			loadNamespaces();
		});

		applyParameters();
		if (typeof callback != "undefined") callback();
	});
}

function getWikiLanguageProject() {
	var language = $('input[name="language"]').val() || "";
	var project = $('input[name="project"]').val() || "";
	if (language == "wikidata") {
		language = "www";
		project = "wikidata";
	}
	var label = language + "." + project;
	return {
		language: language,
		project: project,
		label: label,
		server: label + ".org",
	};
}

function loadNamespaces(callback) {
	if (namespaces_loading) return false;

	var fields = getWikiLanguageProject();
	if (fields.language.length < 2) return false;
	var l = fields.language;
	var p = fields.project;
	var lp = fields.label;
	if (lp == last_namespace_project) return false;

	// ORES
	var wiki = l + "wiki";
	if (p == "wikidata") wiki = "wikidatawiki";
	else if (p != "wikipedia" && l != "species" && l != "commons") wiki = l + p;
	if (
		!Object.hasOwn(ores_data, wiki) ||
		!Object.hasOwn(ores_data[wiki], "models")
	) {
		$("#ores_options").hide();
	} else {
		var current = $("#ores_model_select").val();
		var ores_wiki_data = ores_data[wiki];
		var h = "<option value='any' tt='ores_any'></option>";
		$.each(ores_wiki_data.models, function (model, content) {
			h += "<option value='" + model + "'>" + model + "</option>";
		});
		$("#ores_model_select").html(h);
		$("#ores_model_select").val(current);
		$("#ores_options").show();
		tt.updateInterface($("#ores_options"));
	}

	function namespaceDataLoaded(d) {
		namespaces_loading = false;
		if (typeof d == "undefined") return;
		if (typeof d.query == "undefined") return;
		if (typeof d.query.namespaces == "undefined") return;
		last_namespaces = {};
		max_namespace_id = 0;
		$.each(d.query.namespaces, function (id, v) {
			id *= 1;
			if (id < 0) return;
			var title = v["*"];
			if (title == "") title = "<span tt='namespace_0'></span>"; //_t('namespace_0',l) ;
			last_namespaces[id] = [title, v.canonical || title]; // eslint-disable-line security/detect-object-injection -- id is validated numeric
			if (id > max_namespace_id) max_namespace_id = id;
		});

		last_namespace_project = lp;

		var nsl = [];
		function renderNS(ns) {
			var h = "<div>";
			if (Object.hasOwn(last_namespaces, ns)) {
				var nsData = last_namespaces[ns];
				h += "<label";
				if (nsData[0] != nsData[1])
					h += " title='" + (nsData[1] || "") + "'";
				h +=
					"><input type='checkbox' value='1' ns='" +
					ns +
					"' name='ns[" +
					ns +
					"]'";
				if ($.inArray(ns, namespaces_selected) >= 0) {
					nsl.push(ns);
					h += " checked";
				}
				h += "> ";
				h += nsData[0];
				h += "</label>";
			} else h += "&mdash;";
			h += "</div>";
			return h;
		}

		$(".current_wiki").text(lp);
		h = "";
		h += "<div class='smaller'>";
		for (var ns = 0; ns <= max_namespace_id; ns += 2) {
			if (
				!Object.hasOwn(last_namespaces, ns) &&
				!Object.hasOwn(last_namespaces, ns + 1)
			)
				continue;
			h += "<div class='ns-block'>";
			h += renderNS(ns);
			h += renderNS(ns + 1);
			h += "</div>";
		}
		h += "</div>";
		namespaces_selected = nsl;

		$("#namespaces").html(h);
		$("#namespaces input").change(function () {
			var o = $(this);
			var ns = o.attr("ns") * 1;
			namespaces_selected = jQuery.grep(namespaces_selected, function (value) {
				return value != ns;
			}); // Remove is present
			if (o.is(":checked")) namespaces_selected.push(ns);
		});
	}

	var server = fields.server;
	if (!Object.hasOwn(global_namespace_cache, server)) {
		namespaces_loading = true;
		$.getJSON(
			"https://" +
			server +
			"/w/api.php?action=query&meta=siteinfo&siprop=namespaces&format=json&callback=?",
			function (d) {
				global_namespace_cache[server] = d; // eslint-disable-line security/detect-object-injection -- server is constructed from validated input
				namespaceDataLoaded(d);
			},
		).always(function () {
			namespaces_loading = false;
			if (typeof callback != "undefined") callback();
		});
	} else {
		namespaceDataLoaded(global_namespace_cache[server]); // eslint-disable-line security/detect-object-injection -- server is validated, and already checked via Object.hasOwn above
		namespaces_loading = false;
		if (typeof callback != "undefined") callback();
	}
	return false;
}

// --- Category autocomplete -------------------------------------------------

// `language`/`project` are user input. Only send the typed prefix to known
// Wikimedia project hosts, not to an arbitrary `*.org` domain.
var CATEGORY_AUTOCOMPLETE_PROJECTS = {
	wikipedia: true,
	wiktionary: true,
	wikibooks: true,
	wikinews: true,
	wikiquote: true,
	wikisource: true,
	wikiversity: true,
	wikivoyage: true,
	wikimedia: true,
	mediawiki: true,
};

var CATEGORY_AUTOCOMPLETE_MIN_PREFIX = 3;
var CATEGORY_AUTOCOMPLETE_DELAY_MS = 250;
var CATEGORY_AUTOCOMPLETE_LIMIT = 10;
var CATEGORY_AUTOCOMPLETE_CACHE_LIMIT = 200;

function getCategoryApiHost() {
	var fields = getWikiLanguageProject();
	var language = $.trim(fields.language).toLowerCase();
	var project = $.trim(fields.project).toLowerCase();

	// Mirror the special cases in Platform::get_wiki_for_language_project.
	// Wikidata has no category namespace, so there is nothing to suggest.
	if (language == "wikidata") return null;
	if (language == "commons") return "commons.wikimedia.org";
	if (language == "species") return "species.wikimedia.org";
	if (project == "wikidata") return null;

	if (!/^[a-z0-9-]+$/i.test(language) || !/^[a-z0-9-]+$/i.test(project))
		return null;
	if (!Object.hasOwn(CATEGORY_AUTOCOMPLETE_PROJECTS, project)) return null;
	return language + "." + project + ".org";
}

/// Returns the category being edited: the text on the caret's line before the
/// optional `|depth` suffix. Returns null if the caret is in the depth part or
/// a selection is active.
function getCategoryContext($textarea) {
	var el = $textarea[0];
	if (!el || el.selectionStart !== el.selectionEnd) return null;

	var value = el.value;
	var caret = el.selectionStart;
	var lineStart = value.lastIndexOf("\n", caret - 1) + 1;
	var lineEnd = value.indexOf("\n", caret);
	if (lineEnd == -1) lineEnd = value.length;

	var line = value.slice(lineStart, lineEnd);
	var caretInLine = caret - lineStart;
	var pipe = line.indexOf("|");
	if (pipe != -1 && caretInLine > pipe) return null;

	var prefixEnd = pipe == -1 ? caretInLine : Math.min(caretInLine, pipe);
	return {
		el: el,
		value: value,
		lineStart: lineStart,
		lineEnd: lineEnd,
		line: line,
		pipe: pipe,
		prefix: $.trim(line.slice(0, prefixEnd)),
	};
}

function replaceCategory(context, title) {
	var suffix = context.pipe == -1 ? "" : context.line.slice(context.pipe);
	var replacement = title + suffix;
	context.el.value =
		context.value.slice(0, context.lineStart) +
		replacement +
		context.value.slice(context.lineEnd);
	context.el.selectionStart = context.el.selectionEnd =
		context.lineStart + title.length;
}

function setupCategoryAutocomplete(textarea) {
	var $textarea = $(textarea);
	if ($textarea.length == 0 || $textarea.data("category-autocomplete")) return;
	$textarea.data("category-autocomplete", true);
	$textarea.attr("autocomplete", "off").attr("aria-autocomplete", "list");

	var $menu = $("<div class='petscan-category-suggestions' role='listbox'></div>")
		.attr("aria-hidden", "true")
		.appendTo(document.body);
	var menuId =
		"petscan-category-suggestions-" + Math.random().toString(36).slice(2);
	$menu.attr("id", menuId);
	$textarea.attr("aria-controls", menuId).attr("aria-expanded", "false");

	var items = [];
	var active = -1;
	var visible = false;
	var timer = null;
	var request = null;
	var requestSeq = 0;
	var composing = false;
	var ignoreNextInput = false;
	var cache = new Map();

	function closeMenu() {
		if (timer !== null) {
			clearTimeout(timer);
			timer = null;
		}
		requestSeq++;
		if (request !== null) {
			request.abort();
			request = null;
		}
		items = [];
		active = -1;
		visible = false;
		$menu.hide().empty().attr("aria-hidden", "true");
		$textarea
			.attr("aria-expanded", "false")
			.removeAttr("aria-activedescendant");
	}

	function setActive(index) {
		active = index;
		$menu.children().removeClass("is-active").attr("aria-selected", "false");
		if (index < 0 || index >= items.length) {
			$textarea.removeAttr("aria-activedescendant");
			return;
		}
		var $item = $menu.children().eq(index);
		$item.addClass("is-active").attr("aria-selected", "true");
		$textarea.attr("aria-activedescendant", $item.attr("id"));
		if ($item[0].scrollIntoView) {
			$item[0].scrollIntoView({ block: "nearest" });
		}
	}

	function positionMenu() {
		if (!visible) return;
		var rect = $textarea[0].getBoundingClientRect();
		if (rect.width == 0 && rect.height == 0) {
			closeMenu();
			return;
		}

		var width = Math.min(Math.max(rect.width, 220), window.innerWidth - 16);
		var left = Math.min(Math.max(rect.left, 8), window.innerWidth - width - 8);
		var spaceBelow = window.innerHeight - rect.bottom;
		var maxHeight = Math.min(240, spaceBelow - 8);
		var top = rect.bottom + 2;
		if (maxHeight < 80 && rect.top > spaceBelow) {
			maxHeight = Math.min(240, rect.top - 8);
			top = rect.top - maxHeight - 2;
		}

		$menu.css({
			top: top + "px",
			left: left + "px",
			width: width + "px",
			maxHeight: Math.max(40, maxHeight) + "px",
		});
	}

	function render(titles) {
		items = titles;
		active = -1;
		$menu.empty();
		if (titles.length == 0) {
			closeMenu();
			return;
		}

		$.each(titles, function (index, title) {
			$("<div class='petscan-category-suggestion' role='option'></div>")
				.attr("id", menuId + "-" + index)
				.attr("aria-selected", "false")
				.text(title)
				.appendTo($menu);
		});

		visible = true;
		$menu.attr("aria-hidden", "false").show();
		$textarea.attr("aria-expanded", "true");
		positionMenu();
	}

	function accept() {
		if (!visible || active < 0 || active >= items.length) return false;
		var context = getCategoryContext($textarea);
		if (!context) {
			closeMenu();
			return false;
		}
		replaceCategory(context, items[active]);
		closeMenu();
		return true;
	}

	function requestSuggestions(host, prefix) {
		var key = host + "\n" + prefix;
		if (cache.has(key)) {
			render(cache.get(key));
			return;
		}

		var seq = ++requestSeq;
		request = $.ajax({
			url: "https://" + host + "/w/api.php",
			dataType: "json",
			timeout: 5000,
			data: {
				action: "query",
				list: "allcategories",
				acprefix: prefix,
				aclimit: CATEGORY_AUTOCOMPLETE_LIMIT,
				format: "json",
				origin: "*",
			},
		})
			.done(function (data) {
				if (seq !== requestSeq) return;

				var list = (data.query && data.query.allcategories) || [];
				var titles = [];
				$.each(list, function (index, item) {
					var title = item && (item["*"] || item.category);
					if (typeof title == "string" && title != "") titles.push(title);
				});

				if (cache.size >= CATEGORY_AUTOCOMPLETE_CACHE_LIMIT) cache.clear();
				cache.set(key, titles);

				var context = getCategoryContext($textarea);
				if (
					context &&
					context.prefix == prefix &&
					getCategoryApiHost() == host
				) {
					render(titles);
				}
			})
			.fail(function () {
				if (seq === requestSeq) closeMenu();
			})
			.always(function () {
				if (seq === requestSeq) request = null;
			});
	}

	function schedule() {
		if (composing) return;
		var context = getCategoryContext($textarea);
		if (
			!context ||
			context.prefix.length < CATEGORY_AUTOCOMPLETE_MIN_PREFIX
		) {
			closeMenu();
			return;
		}

		var host = getCategoryApiHost();
		if (!host) {
			closeMenu();
			return;
		}

		var prefix = context.prefix;
		closeMenu();
		var cached = cache.get(host + "\n" + prefix);
		if (cached) {
			render(cached);
			return;
		}
		timer = setTimeout(function () {
			timer = null;
			var current = getCategoryContext($textarea);
			if (!current || current.prefix != prefix || getCategoryApiHost() != host)
				return;
			requestSuggestions(host, prefix);
		}, CATEGORY_AUTOCOMPLETE_DELAY_MS);
	}

	$textarea.on("input", function (e) {
		var original = e.originalEvent || e;
		if (
			composing ||
			original.isComposing ||
			original.inputType == "insertCompositionText"
		)
			return;
		if (ignoreNextInput) {
			ignoreNextInput = false;
			closeMenu();
			return;
		}
		if (
			original.inputType &&
			/^insertFrom(Paste|Drop)$/.test(original.inputType)
		) {
			closeMenu();
			return;
		}
		schedule();
	});

	$textarea.on("paste drop", function () {
		ignoreNextInput = true;
		closeMenu();
	});

	$textarea.on("compositionstart", function () {
		composing = true;
		closeMenu();
	});

	$textarea.on("compositionend", function () {
		composing = false;
		schedule();
	});

	$textarea.on("keydown", function (e) {
		// A paste/drop without a following `input` event must not suppress the
		// next real keystroke.
		ignoreNextInput = false;
		if (e.isComposing || e.keyCode == 229) return;
		if (!visible) return;
		if (e.ctrlKey || e.metaKey || e.altKey) return;
		if (e.shiftKey) {
			closeMenu();
			return;
		}

		if (e.key == "ArrowDown") {
			e.preventDefault();
			if (items.length > 0) setActive((active + 1) % items.length);
		} else if (e.key == "ArrowUp") {
			e.preventDefault();
			if (items.length > 0)
				setActive(active <= 0 ? items.length - 1 : active - 1);
		} else if (e.key == "Escape") {
			e.preventDefault();
			closeMenu();
		} else if (e.key == "Tab") {
			if (active >= 0) {
				e.preventDefault();
				accept();
			} else {
				closeMenu();
			}
		} else if (e.key == "Enter") {
			if (active >= 0) {
				e.preventDefault();
				accept();
			} else {
				// Enter still means "new category", even while suggestions are shown.
				closeMenu();
			}
		} else if (
			e.key == "ArrowLeft" ||
			e.key == "ArrowRight" ||
			e.key == "Home" ||
			e.key == "End" ||
			e.key == "PageUp" ||
			e.key == "PageDown"
		) {
			closeMenu();
		}
	});

	$menu.on("mousedown", ".petscan-category-suggestion", function (e) {
		e.preventDefault();
		setActive($(this).index());
		accept();
	});
	$menu.on("mouseenter", ".petscan-category-suggestion", function () {
		setActive($(this).index());
	});

	$textarea.on("blur", function () {
		setTimeout(closeMenu, 100);
	});
	$textarea.on("click", closeMenu);

	$(window).on("scroll resize", positionMenu);
}

var autolist;

// Converts a WDQ input box to SPARQL via wdq2sparql, if possible
function wdq2sparql(wdq, sparql_selector) {
	$(sparql_selector).prop("disabled", true);

	$.get(
		"/wdq2sparql/?" + encodeURIComponent(wdq),
		function (d) {
			$(sparql_selector).prop("disabled", false);
			if (d.status != "OK") {
				alert(_t("wdq2sparql_fail"));
				return;
			}
			var sparql = $.trim(d.sparql);
			sparql = sparql.replace(/^prefix.+$/gim, "");
			sparql = sparql.replace(/\s+/g, " ");
			sparql = sparql.replace(/\s*\.\s*\}\s*$/g, " }");
			sparql = $.trim(sparql);
			$(sparql_selector).val(sparql);
		},
		"json",
	);

	return false;
}

function loadThumbnail(img) {
	//	if ( img.css('display') === 'none' ) return ; // Hacking around Chrome bug; should be: if ( !img.is(':visible') ) return ;
	if (!img.is_on_screen()) return;
	img.removeClass("pre_thumb");
	img.attr({ src: img.attr("src2load") });
}

function generateThumbnailView() {
	var h = "<div id='thumbnails' class='card-columns'></div>";
	$("#main_table").after(h);

	$("#main_table tbody tr").each(function (index) {
		var tr = $(this);
		var td = $(tr.find("td.link_container").get(0));
		var a = $(td.find("a.pagelink").get(0));
		var selected = tr.find("input.row-select").prop("checked");
		var url =
			a
				.attr("href")
				.replace(/\/wiki\/File(:|%3[aA])/, "/wiki/Special:Redirect/file/") +
			"?width=" +
			thumbnail_size;
		var h = "";
		h += '<div class="card">';
		h +=
			'<div style="text-align:center"><a class="thumblink"><img class="card-img-top pre_thumb" src2load="' +
			url +
			'" alt="' +
			"??" +
			'" border=0 /></a></div>';
		h += '<div class="card-block">';
		h += '<p class="card-text">';
		h +=
			"<input type='checkbox' class='thumb-select' data-row='" +
			index +
			"' " +
			(selected ? "checked" : "") +
			" /> ";
		h += $("<div>").append(a.clone()).html();
		h += "</p>";
		h += "</div>";
		h += "</div>";
		var card = $(h);
		card.find("a.thumblink").attr({ href: a.attr("href"), target: "_blank" });
		$("#thumbnails").append(card);
	});

	$("#thumbnails").on("change", ".thumb-select", function () {
		$("#main_table tbody tr")
			.eq($(this).data("row"))
			.find("input.row-select")
			.prop("checked", this.checked);
	});

	// Load thumbnails on demand
	$(window).scroll(function () {
		$("#thumbnails img.pre_thumb").each(function () {
			loadThumbnail($(this));
		});
	});
}

function syncThumbnailSelection() {
	$("#main_table tbody tr").each(function (index) {
		var checked = $(this).find("input.row-select").prop("checked");
		$("#thumbnails .thumb-select").eq(index).prop("checked", checked);
	});
}

// Add/replace a query parameter on a (possibly relative) href.
function hrefWithParam(href, key, value) {
	if (!href) return href;
	try {
		var u = new URL(href, window.location.origin);
		// Only rewrite links on this tool; leave external links (e.g. WDFIST)
		// untouched.
		if (u.origin !== window.location.origin) return href;
		u.searchParams.set(key, value);
		return u.pathname + (u.search || "") + u.hash;
	} catch (e) {
		return href;
	}
}

// Show the titles or thumbnails result view and keep the selection in the
// permalink/URL, so a saved query reopens in the same view (issue #105).
function setResultsMode(mode, updateParams) {
	var $radios = $('#file_results input[name="results_mode"]');
	if ($radios.length === 0) return;
	$radios.filter('[value="' + mode + '"]').prop("checked", true);

	if (updateParams) {
		if ($("#main_form input[name='results_mode']").length === 0) {
			$("#main_form").append("<input type='hidden' name='results_mode' />");
		}
		$("#main_form input[name='results_mode']").val(mode);
		$("#permalink a").each(function () {
			var a = $(this);
			a.attr("href", hrefWithParam(a.attr("href"), "results_mode", mode));
		});
	}

	if (mode == "titles") {
		if ($("#thumbnails").length) $("#thumbnails").hide();
		$("#main_table").show();
		return;
	}

	// mode == "thumbnails"
	if ($("#thumbnails").length === 0) generateThumbnailView();
	syncThumbnailSelection();
	$("#main_table").hide();
	$("#thumbnails").show();
	$(window).scroll();
}

// Make the results table columns click-to-sort (issue #162).
function sortValue(text) {
	var compact = text.replace(/[\s,]/g, "");
	if (/^[-+]?\d+(\.\d+)?$/.test(compact)) return parseFloat(compact);
	return text.toLocaleLowerCase();
}

function setupSortableResults() {
	var $table = $("#main_table");
	if ($table.length === 0) return;
	var $ths = $table.find("thead tr th");
	$ths.each(function (index) {
		var $th = $(this);
		// Leave the select-all checkbox and the image column alone.
		if ($th.find("input").length) return;
		if ($th.attr("tt") === "h_image") return;
		if ($.trim($th.text()) === "" && typeof $th.attr("tt") == "undefined") return;
		$th.addClass("sortable").on("click", function () {
			var ascending = !$th.hasClass("sort-desc");
			$ths.removeClass("sort-asc sort-desc");
			$th.addClass(ascending ? "sort-asc" : "sort-desc");
			var rows = $table.find("tbody tr").get();
			rows.sort(function (ra, rb) {
				var va = sortValue($(ra).children("td").eq(index).text());
				var vb = sortValue($(rb).children("td").eq(index).text());
				var c;
				if (typeof va == "number" && typeof vb == "number") c = va - vb;
				else c = String(va).localeCompare(String(vb));
				return ascending ? c : -c;
			});
			var $tbody = $table.find("tbody");
			$.each(rows, function (dummy, row) {
				$tbody.append(row);
			});
			// The thumbnail view mirrors table order; rebuild it if shown.
			if ($("#thumbnails").length) {
				$("#thumbnails").remove();
				generateThumbnailView();
				syncThumbnailSelection();
			}
		});
	});
}

function validateSourceCombination() {
	var o = $('input[name="source_combination"]');
	var text = $.trim(o.val());
	var reg =
		/^( and | or | not |categories|sparql|pagepile|manual|wikidata|search|\(|\)| )*$/gi;
	var op = $(o.parents("div.input-group").get(0));
	if (reg.test(text)) {
		op.removeClass("has-danger");
		$("#doit").prop("disabled", false);
	} else {
		op.addClass("has-danger");
		$("#doit").prop("disabled", true);
	}
	return false;
}

var example_list = [];

function showExamples(filter) {
	var h = "";
	$("#example_list").html(h);
	$.each(example_list, function (dummy, example) {
		if (filter != "") {
			var desc = example.desc.toLowerCase();
			var words = filter.toLowerCase().split(/\s+/);
			var found = 0;
			var max_words = 0;
			$.each(words, function (k, v) {
				if (v == "") return;
				max_words++;
				if (null !== desc.match(v)) found++;
			});
			if (found != max_words) return;
		}
		var row = $("<div style='display:table-row'></div>");
		row.html(
			"<div class='example_psid'><a href='?psid=" +
			example.psid +
			"'>" +
			example.psid +
			"</a></div>",
		);
		row.append($("<div class='example_desc'></div>").text(example.desc));
		$("#example_list").append(row);
	});

	if (filter != "") return;

	$("#example_dialog").modal("show");
}

function addExamples() {
	//	$('#example_dialog').on('shown.bs.modal',function(){$('#example_search').focus(); return false}) ;
	var o = $('a[tt="examples"]');
	o.click(function () {
		$("#example_search").val("");
		if (example_list.length === 0) {
			$.getJSON(
				"https://meta.wikimedia.org/w/api.php?action=parse&prop=wikitext&page=PetScan/Examples&format=json&callback=?",
				function (d) {
					var rows = d.parse.wikitext["*"].split("\n");
					$.each(rows, function (dummy, row) {
						var m = row.match(/^;\s*(\d+)\s*:(.*)$/);
						if (m === null) return;
						example_list.push({ psid: m[1], desc: m[2] });
					});
					showExamples("");
				},
			);
		} else {
			showExamples("");
		}
		return false;
	});

	$("#example_search").keyup(function () {
		var filter = $("#example_search").val();
		showExamples(filter);
	});
}

function initializeInterface() {
	var p = getUrlVars();

	// Ensure NS0 is selected by default
	var cnt = 0;
	$.each(p, function (k, v) {
		cnt++;
	});
	if (cnt === 0) p["ns[0]"] = 1;

	// Legacy parameters
	if (typeof p.category != "undefined" && (p.categories || "") == "")
		p.categories = p.category;
	if (typeof p.cats != "undefined" && (p.categories || "") == "")
		p.categories = p.cats;
	if (typeof p.wdqs != "undefined") p.sparql = p.wdqs;
	if (typeof p.statementlist != "undefined") p.al_commands = p.statementlist;
	if (typeof p.comb_subset != "undefined") p.combination = "subset";
	if (typeof p.comb_union != "undefined") p.combination = "union";
	if (typeof p.get_q != "undefined") p.wikidata_item = "any";
	if (typeof p.wikidata != "undefined") p.wikidata_item = "any";
	if (typeof p.wikidata_no_item != "undefined") p.wikidata_item = "without";
	if (typeof p.giu != "undefined") p.file_usage_data = "on";

	params = $.extend({}, default_params, p);
	params.sortby = params.sortby.replace(/ /g, "_");
	$("#ores_model_select").val(params.ores_type);

	// Pre-select file_media_types options from URL param (pipe-separated)
	if (typeof params.file_media_types != "undefined" && params.file_media_types !== "") {
		var selectedTypes = params.file_media_types.split("|");
		$("#file_media_types_select").val(selectedTypes);
		$("#file_media_types_input").val(params.file_media_types);
	}

	// Combine multi-select values into a single pipe-separated hidden input on submit
	$("#main_form").on("submit", function () {
		var $sel = $("#file_media_types_select");
		var vals = $sel.val() || [];
		$("#file_media_types_input").val(vals.join("|"));
		$sel.prop("disabled", true);
	});

	$.each(["yes", "any", "no"], function (k, v) {
		let base = "cb_labels_" + v + "_";
		if (
			(params[base + "l"] || "") == "" &&
			(params[base + "a"] || "") == "" &&
			(params[base + "d"] || "") == ""
		) {
			params[base + "l"] = "1";
		}
	});

	var l = "en";
	if (typeof params.interface_language != "undefined") {
		l = params.interface_language;
	} else {
		var stored = getStoredInterfaceLanguage();
		if (stored !== null) l = stored;
	}

	loadInterface(l, function () {
		if (typeof window.AutoList != "undefined") autolist = new AutoList();
		if (
			params.results_mode === "thumbnails" ||
			params.results_mode === "titles"
		) {
			setResultsMode(params.results_mode, true);
		}
	});
	$('input[name="language"]').focus();

	$("#main_form ul.nav-tabs a").click(function (e) {
		e.preventDefault();
		var o = $(this);
		$('input[name="active_tab"]').val(o.attr("href").replace(/^\#/, ""));
	});

	$("#wdq2sparql").click(function (e) {
		e.preventDefault();
		var wdq = prompt(_t("wdq2sparql_prompt"), "");
		if (wdq == null || $.trim(wdq) == "") return false;
		wdq2sparql(wdq, 'textarea[name="sparql"]');
		return false;
	});

	$('input[name="source_combination"]').keyup(validateSourceCombination);

	addExamples();

	$("#file_results label").change(function () {
		var o = $('#file_results input[name="results_mode"]:checked');
		setResultsMode(o.val(), true);
	});

	function highlightMissingWiki(n1, n2) {
		var o = $('[name="' + n1 + '"]');
		var wo = $('input[name="' + n2 + '"]');
		var text = o.val();
		var wiki = wo.val();
		//		var wop = $(wo.parents("div.input-group").get(0)) ;
		if ($.trim(text) != "" && !wiki.match(/(wiki|source|quote)\s*$/)) {
			//$.trim(wiki) == '' ) {
			wo.addClass("is-invalid");
			$("#doit").prop("disabled", true);
		} else {
			wo.removeClass("is-invalid");
			$("#doit").prop("disabled", false);
		}

		if (n1 == "common_wiki_other") {
			$("input:radio[name=common_wiki]")[5].checked = true;
		}
	}
	$('[name="manual_list"]').keyup(function () {
		highlightMissingWiki("manual_list", "manual_list_wiki");
	});
	$('[name="search_query"]').keyup(function () {
		highlightMissingWiki("search_query", "search_wiki");
	});
	$('[name="manual_list_wiki"]').keyup(function () {
		highlightMissingWiki("manual_list", "manual_list_wiki");
	});
	$('[name="search_wiki"]').keyup(function () {
		highlightMissingWiki("search_query", "search_wiki");
	});
	$('[name="common_wiki_other"]').keyup(function () {
		highlightMissingWiki("common_wiki_other", "common_wiki_other");
	});
	highlightMissingWiki("manual_list", "manual_list_wiki");
	highlightMissingWiki("search_query", "search_wiki");

	$("#tab-list").click(function () {
		if ($("#main_form div.tab-pane").length > 0) {
			$("#tab-list").text(_t("toggle_tabs"));
			$("#main_form ul.nav-tabs").hide();
			$("#main_form div.tab-pane")
				.addClass("former-tab-pane")
				.removeClass("tab-pane");
		} else {
			$("#tab-list").text(_t("toggle_list"));
			$("#main_form ul.nav-tabs").show();
			$("#main_form div.former-tab-pane")
				.addClass("tab-pane")
				.removeClass("former-tab-pane");
		}
	});

	// Deactivate REDIRECTS when showing only pages without item. This will be a mess otherwise, few users would think to change that setting. It can always be changed back manually.
	$('input[name="wikidata_item"][value="without"]').click(function (e) {
		$('input[name="show_redirects"][value="no"]').prop("checked", true);
	});

	$("#quick_wikipedia").click(function () {
		$("input[name='language']").val("en");
		$("input[name='project']").val("wikipedia");
		loadNamespaces();
		return false;
	});
	$("#quick_commons").click(function () {
		$("input[name='language']").val("commons");
		$("input[name='project']").val("wikimedia");
		// Commons queries almost always want files. Only do this on an explicit
		// click, never while loading a PSID or URL parameters, so existing
		// queries keep exactly the namespaces they were saved with.
		selectNamespace(6);
		loadNamespaces();
		return false;
	});
	$("#quick_wikispecies").click(function () {
		$("input[name='language']").val("species");
		$("input[name='project']").val("wikimedia");
		loadNamespaces();
		return false;
	});
	$("#quick_wikidata").click(function () {
		$("input[name='language']").val("wikidata");
		$("input[name='project']").val("wikimedia");
		loadNamespaces();
		return false;
	});

	setupCategoryAutocomplete($('textarea[name="categories"]'));
	setupCategoryAutocomplete($('textarea[name="negcats"]'));
	setupResultMultiSelect();
	setupSortableResults();

	$("#ns_select_all").click(function (e) {
		e.preventDefault();
		$("#namespaces input[type='checkbox']")
			.prop("checked", true)
			.trigger("change");
	});
	$("#ns_select_none").click(function (e) {
		e.preventDefault();
		$("#namespaces input[type='checkbox']")
			.prop("checked", false)
			.trigger("change");
	});
}

// Select a namespace in the form without discarding the user's other
// selections. Safe before the namespace list has loaded: renderNS() reads
// namespaces_selected when it builds the checkboxes.
function selectNamespace(ns) {
	ns *= 1;
	if ($.inArray(ns, namespaces_selected) < 0) namespaces_selected.push(ns);
	$("#namespaces input[ns='" + ns + "']").prop("checked", true);
}

function setupResultMultiSelect() {
	var $table = $("#main_table");
	if ($table.length === 0) return;

	var $qcb = $table.find("input.qcb");
	if ($qcb.length) {
		$qcb.addClass("row-select");
		$table.find("thead tr th").first()
			.html("<input type='checkbox' id='row_select_all' />");
	} else {
		$table.find("thead tr")
			.prepend("<th><input type='checkbox' id='row_select_all' /></th>");
		$table.find("tbody tr")
			.prepend("<td><input type='checkbox' class='row-select' /></td>");
	}

	var $toolbar = $(
		"<div class='row-select-toolbar' style='margin-bottom:8px'>" +
		"<button type='button' class='btn btn-sm btn-outline-primary' id='open_selected_btn' tt='open_selected'></button> " +
		"<span class='smaller' tt='open_selected_note'></span>" +
		"</div>"
	);
	$table.before($toolbar);
	if (typeof tt !== "undefined" && tt.updateInterface) {
		tt.updateInterface($toolbar);
	}

	$("#row_select_all").on("click", function () {
		$(".row-select").prop("checked", this.checked);
		syncThumbnailSelection();
	});

	var lastIndex = null;
	$(document).on("click", ".row-select", function (e) {
		var $boxes = $(".row-select");
		var idx = $boxes.index(this);
		if (e.shiftKey && lastIndex !== null) {
			var start = Math.min(lastIndex, idx);
			var end = Math.max(lastIndex, idx);
			var checked = this.checked;
			$boxes.slice(start, end + 1).prop("checked", checked);
		}
		lastIndex = idx;
		syncThumbnailSelection();
	});

	$("#open_selected_btn").on("click", function () {
		var urls = [];
		$(".row-select:checked").each(function () {
			var href = $(this).closest("tr").find("a.pagelink").first().attr("href");
			if (href) urls.push(href);
		});
		if (urls.length === 0) return;
		if (urls.length > 20 && !confirm("Open " + urls.length + " tabs?")) return;
		urls.forEach(function (url) {
			window.open(url, "_blank");
		});
	});
}

$(document).ready(function () {
	var running = 2;
	function fin() {
		running--;
		if (running > 0) return;
		tt.addILdropdown("#interface_languages_wrapper");
		initializeInterface();
	}
	tt = new ToolTranslation({
		tool: "petscan",
		language: "en",
		fallback: "en",
		highlight_missing: true,
		callback: function () {
			fin();
		},
		onUpdateInterface: function () {
			setInterfaceLanguage(tt.language);
		},
	});

	fetch("https://ores.wikimedia.org/v3/scores/")
		.then((response) => response.json())
		.then((data) => {
			ores_data = data;
			fin();
		})
		.catch(fin);
});
