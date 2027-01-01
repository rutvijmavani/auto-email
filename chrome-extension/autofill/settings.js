// Autofill's settings: the fill, the drafts and the field scan. No keys in here.
// The job-capture settings stay in ../config.js.

// Autofill field scan (field_scan.js and scan/), read-only stage.
const AUTOFILL_SCAN_SETTLE_MS = 800;        // quiet time after page changes before scanning
const AUTOFILL_SCAN_MAX_WAIT_MS = 5000;     // scan anyway if the page never goes quiet
const AUTOFILL_OPTION_WAIT_MS = 2000;       // wait for a dropdown to open or close
const AUTOFILL_OPTION_POLL_MS = 100;
const AUTOFILL_LOG_ERRORS_MAX = 20;          // errors of this extension written to the server log per page (a loop must not flood it)
const AUTOFILL_EVIDENCE_CHOICES_MAX = 8;     // choices of the list named in a failure's evidence
const AUTOFILL_EVIDENCE_TEXT_MAX = 60;       // characters kept per choice there
const AUTOFILL_LOG_RESULT_MAX = 80;         // lines of one fill's result written to the log
const AUTOFILL_ASK_RETRY_MS = 600;         // a sleeping or restarted extension worker drops the first message: ask again once after this
const AUTOFILL_CX_ITEMS = '[role="gridcell"], [role="option"]';   // one choice of an Oracle list: older pages use cells, newer ones options
const AUTOFILL_JOB_LINE_MISSING = 'not found';   // the panel's company / job title line, when a part is not decided
const AUTOFILL_JOB_LINE_REFRESH_MS = 2000;   // the line is read again while the panel is up: the clues arrive late
const AUTOFILL_LONG_ANSWER_CHARS = 250;   // an answer longer than this is an essay for one job: never kept (the question's length does not matter)
const AUTOFILL_DIAL_CODE = /^\+\d{1,4}\b/;   // what a phone box's country-code list shows: "+1 (United States)"
const AUTOFILL_BLOCK_WAIT_MS = 8000;        // wait for a new job/school block or pop-up after "Add"
const AUTOFILL_AUTO_READ = true;            // open dropdowns on their own to read their choices
const AUTOFILL_IDLE_MS = 1500;              // only while the user has been idle this long
const AUTOFILL_MAX_TEXT = 2000;             // characters kept per label or choice
const AUTOFILL_MAX_OPTIONS = 300;          // choices kept per dropdown
const AUTOFILL_SCAN_SKIP_HOSTS = ['www.linkedin.com', 'www.indeed.com'];
// The report also says how each kind of box is built (the page's code around it, answers removed).
const AUTOFILL_SHAPE_LEVELS = 3;            // how far above a box that code is taken from
const AUTOFILL_SHAPE_MAX_CHARS = 4000;      // characters kept per piece of code
const AUTOFILL_SHAPE_LIST_ITEMS = 5;        // choices kept per list inside it
const AUTOFILL_MAX_SHAPES = 20;             // kinds of box kept per page
const AUTOFILL_SHAPE_PARENTS = 8;           // parents named for a box whose question repeats
// Local autofill prototype server (autofill_prototype/server.py), on this PC only.
const AUTOFILL_SERVER = 'http://127.0.0.1:5055';
// Said when the server does not answer: the panel turns red and shows it.
const AUTOFILL_SERVER_DOWN = 'Autofill server is not running. Start it on this PC: python autofill_prototype/server.py';

// A degree as people write it -> how the form's list starts.
const AUTOFILL_DEGREE_NAMES = {
  "master of business administration": ['mba'],
  "master's": ['ms', 'msc', 'ma', 'meng', 'mtech', 'mcs', 'master', 'masters'],
  "bachelor's": ['bs', 'bsc', 'ba', 'be', 'beng', 'btech', 'bachelor', 'bachelors'],
  'doctor of philosophy': ['phd', 'doctorate'],
  associate: ['aa', 'associate', 'associates'],
};
// A stored answer -> what a form's list may call the same answer.
const AUTOFILL_DECLINE = ["i don't wish to answer", "i don't want to answer", 'decline to self identify',
  'decline to answer', 'prefer not to say', 'i prefer not to answer'];
const AUTOFILL_ANSWER_NAMES = {
  male: ['man'],
  female: ['woman'],
  man: ['male'],
  woman: ['female'],
  no: ['i have not worked', 'i have never worked'],
  ...Object.fromEntries(AUTOFILL_DECLINE.map((name) => [name, AUTOFILL_DECLINE])),
};
// A school the list does not have: these are typed, in turn, to find the "not listed" choice.
const AUTOFILL_NOT_LISTED_NAMES = ['other', 'not listed', 'unknown'];
const AUTOFILL_NOT_LISTED_WORDS = /^(other\b|unknown\b|((my )?(school|university|college)( is)? )?not listed\b)/i;
// What an open list says when it has finished and found nothing.
const AUTOFILL_NO_RESULT_WORDS = /no (items|options|results|matches)|not found/i;
// How a pick that is not the stored text was made (autofill_prototype/choose.py).
const AUTOFILL_METHOD_NAMES = { lookup: 'state/country lookup', home: 'your saved state', nli: 'NLI' };
// General filler (any site): how the application form and its questions are recognised.
const AUTOFILL_RESUME_WORDS = /r[eé]sum[eé]|curriculum vitae|(?<![a-z])cv(?![a-z])/i;
const AUTOFILL_COVER_WORDS = /cover.?letter/i;
const AUTOFILL_RESUME_LEVELS = 4;           // how far above an upload box to look for those words
const AUTOFILL_RESUME_NEAR_TEXT = 300;      // a bigger block around the box says nothing about it
// A form whose button says this is not the application (job alerts, sign-in, search).
const AUTOFILL_OTHER_FORM_WORDS = /notify|subscribe|job alert|sign ?in|log ?in|sign ?up|search|talent (community|network)/i;
// Answers are a draft until the application is sent. What a click did decides it (autofill/step-*.js),
// not the button's words: the page is read before the click and again once it has gone quiet.
const AUTOFILL_STEP_POLL_MS = 250;          // how often the page is read while it settles
const AUTOFILL_STEP_QUIET_MS = 1000;        // the page must stay unchanged this long
const AUTOFILL_STEP_MAX_MS = 8000;          // judge anyway after this long
const AUTOFILL_STEP_PENDING_MS = 60000;     // a click that left the page is judged on the next page within this
const AUTOFILL_STEP_UNSURE_WAIT_MS = 900000; // an unsure click may still send the form after a human check (15 min)
const AUTOFILL_STEP_MIN_VALUE_LEN = 4;      // shorter answers ("no", "NJ") say nothing about a request's body
const AUTOFILL_STEP_MATCH_VALUES = 2;       // answers a request must carry to count as "the application was sent"
// Workday says itself what a click did (seen in a real application): the last page's "Submit" sends
// the finalize call, every "Next" sends the validate call. Each is a method and an address shape.
const AUTOFILL_WORKDAY_CALLS = {
  submit: { method: 'POST', url: /^https:\/\/[^/]+\.myworkdayjobs\.com\/wday\/cxs\/[^/]+\/jobapplication\/[^/?]+\/finalize(\?|$)/i },
  next: { method: 'PUT', url: /^https:\/\/[^/]+\.myworkdayjobs\.com\/wday\/calypso\/cxs\/jobapplication\/[^/]+\/package\/[^/?]+\/validate(\?|$)/i },
};
// Greenhouse: Submit is a POST to the job's own address, /<board>/jobs/<number> (seen answering 200),
// and the page then moves to ".../jobs/<number>/confirmation". The captcha calls beside it go to other
// hosts, so only Greenhouse's own address counts. A board may sit on any page (embedded in a company's
// site), so the page is never part of the rule.
const AUTOFILL_GREENHOUSE_CALLS = {
  submit: { method: 'POST', url: /^https:\/\/[^/]*greenhouse\.io\/[^/]+\/jobs\/\d+\/?(\?|$)/i },
  done: /\/jobs\/\d+\/confirmation\/?(\?|$)/i,
};
// Oracle Cloud ("Candidate Experience"): the application is sent by a POST to the collection itself
// (seen answering 201 on a real Submit). "...Drafts" is the save-as-you-type call, so the path must
// end right after "recruitingCEJobApplications". No call is known for a "Next" step: it is told by the step
// number in the page address going up. The host is never part of the rule: Oracle sites run on many hosts (and on
// companies' own domains), so only Oracle's own API path counts.
const AUTOFILL_ORACLE_CALLS = {
  submit: { method: 'POST', url: /^https:\/\/[^/]+\/hcmRestApi\/resources\/[^/]+\/recruitingCEJobApplications(\?|$)/i },
  // The step number in the page address ("/apply/section/2"): Next sends no call, the page moves on by itself.
  step: /\/apply\/section\/(\d+)/i,
};
// Oracle's work and school sections are told by the words on their "Add" button; the pop-up that
// opens has its own "Save". A date there is two boxes ("Start Date Month", or just "Month" with the
// date named by the box's own name: startDate / endDate).
const AUTOFILL_ORACLE_SECTIONS = { work: /experience|employ|work|job/i, school: /education|school|degree|academic/i };
// the pop-up's confirm button: "SAVE" when editing, "ADD EDUCATION" (same button) when adding a new entry
const AUTOFILL_DIALOG_SAVE = /^(save|add\b.*)$/i;
// What is sent to the server when the page has a shape the fill did not understand (structure only, never your answers).
const AUTOFILL_UNKNOWN_LABELS_MAX = 12;   // box names sent with it
const AUTOFILL_STRUCT_BOXES_MAX = 60;      // boxes described in that report
const AUTOFILL_STRUCT_BUTTONS_MAX = 30;    // buttons described in it
const AUTOFILL_STRUCT_CHOICES_MAX = 15;    // choices named for a list that the page has already drawn
const AUTOFILL_STRUCT_TEXT_MAX = 60;       // characters of a label, button text or choice kept
const AUTOFILL_STRUCT_DEPTH = 5;           // how many parents of a box are named (tag and role only)
const AUTOFILL_PROBLEMS_MAX = 40;          // left-for-you lines sent with it
const AUTOFILL_DATE_PART = /^(?:(.*?)\s*)?(month|day|year)$/i;
const AUTOFILL_DATE_NAMES = { start: /start|from/i, end: /end|to\b|graduat/i };
// The application log (app-log-store.js): application > step > click, one list in extension storage.
const AUTOFILL_APPS_KEY = 'autofillApps';
const AUTOFILL_MAX_APPS = 20;               // applications kept (the oldest go first)
const AUTOFILL_MAX_APP_STEPS = 60;          // steps kept per application
const AUTOFILL_MAX_STEP_CLICKS = 50;        // clicks kept per step
const AUTOFILL_APP_IDLE_MS = 30 * 60 * 1000;   // a tab quiet this long starts a new application
const AUTOFILL_OLD_LOG_KEYS = ['autofillScans', 'autofillClicks', 'autofillRequests'];   // the three lists it replaced: dropped
const AUTOFILL_LOG_TEXT_MAX = 60;           // characters of a button's text / attribute kept in the log
const AUTOFILL_LOG_ATTRS_MAX = 8;           // data-* attributes of a button kept in the log
const AUTOFILL_ID_MIN_LEN = 6;              // shortest number / code taken as a possible application id
const AUTOFILL_ID_PER_REQUEST = 5;          // ids kept per request in the click log
const AUTOFILL_ID_MEMORY = 60;              // ids remembered between clicks (to see one reused on the next page)
const AUTOFILL_NOTE_MAX = 200;             // characters kept of a message block, to see it is new
const AUTOFILL_ERROR_SELECTOR = '[aria-invalid="true"], [role="alert"], [class*="error" i], [class*="invalid" i]';
const AUTOFILL_MESSAGE_SELECTOR = '[role="status"], [aria-live], [class*="success" i], [class*="thank" i], [class*="confirm" i], [class*="alert" i], [class*="banner" i], [class*="notification" i], [class*="message" i]';
const AUTOFILL_MARK_MS = 3000;              // how long a field stays highlighted after an answer filled it
const AUTOFILL_DRAFT_DELAY_MS = 800;       // quiet time after typing before the draft is updated
const AUTOFILL_DRAFT_KEEP_MS = 24 * 60 * 60 * 1000;   // a never-submitted draft is dropped after this
const AUTOFILL_SEND_RETRY_MINUTES = 1;      // how often submitted answers wait to be sent again
// The application log (design 11.8): numbers about each Fill click, sent to the VM after Submit.
const AUTOFILL_FILL_LOG_PATH = '/autofill/fills';
const AUTOFILL_FILL_LOG_BATCH = 50;         // fills sent in one message
const AUTOFILL_FILL_LOG_KEEP_MS = 7 * 24 * 60 * 60 * 1000;   // a submitted fill the VM never confirmed is dropped after this
// The pages of one application share a draft: these address endings and parameters say which one.
const AUTOFILL_DRAFT_PAGE_PATH = /\/(apply|application)(\/.*)?$/i;
const AUTOFILL_DRAFT_ID_PARAMS = ['gh_jid', 'token', 'for', 'job', 'jobId'];
// Never kept in the browser (the server never saves these either).
const AUTOFILL_SECRET_WORDS = /password|passcode|verification code|security (answer|code)|social security|\bssn\b|national id|passport|tax id|card number|date of birth/i;
// The first option of a list that only asks you to choose.
const AUTOFILL_PLACEHOLDER_WORDS = /^[-—\s]*(select|choose|please (select|choose)|make a selection)\b|^[-—\s]*$/i;
// SuccessFactors: its dropdown is a text box of this class with a list beside it; "No Selection" is
// that list's empty choice. A work or school entry is one table layout. Its dates are UI5 pickers
// (widgets/ui5-date.js), written the way the picker's placeholder says; this pattern is the fallback.
const AUTOFILL_SF_PICKLIST_CLASS = 'rcmpaginatedselectinput';
const AUTOFILL_SF_NO_SELECTION = /^no selection$/i;
// the page after the submit (seen on a real form): "Your Application has been sent. Thank you!"
const AUTOFILL_SF_SENT = /your application has been sent/i;
const AUTOFILL_SF_ENTRY = 'table.axial';
// the "+ Add Another" link of a section; its aria-label names the section. Seen on a real form: only the
// education one ("Add Another What is your educational background?"); the work wording is a guess.
const AUTOFILL_SF_ADD = 'a[role="button"].fd-link';
const AUTOFILL_SF_SECTIONS = { school: /educat/i, work: /work|employ|experience/i };
const AUTOFILL_UI5_DATE_PATTERN = 'MM/DD/YYYY';
// Avature (seen on a real form): every question sits in a "fieldSpecPadder"; its title (with a trailing
// colon and a "*" when required) is in .specTitle, or .datasetspecTitle inside a repeating entry. A date
// is a text box in a ".DateFormField" whose placeholder is the pattern ("mm/dd/yy"); that box has no
// <label>. A work or school entry is one div "multipleDatasetEntry_<field>_<n>"; the title text of the
// date boxes is NOT in the scan, so which date is the start and which the end is read from the page.
const AUTOFILL_TYPED_DATE_FIELD = '.DateFormField';
const AUTOFILL_TYPED_DATE_TITLE = '.datasetspecTitle, .specTitle';
const AUTOFILL_TYPED_DATE_PATTERN = /^(mm|dd|yy|yyyy)[\/.-](mm|dd|yy|yyyy)([\/.-](mm|dd|yy|yyyy))?$/i;
const AUTOFILL_AVATURE_ENTRY = 'div[id^="multipleDatasetEntry_"]';
// iCIMS repeats blocks. These hold facts about you (the first block is used); work and school
// blocks are filled from your saved jobs and schools. The value names the block: "Phone type".
const AUTOFILL_ICIMS_ENTRIES = {
  'PersonProfileFields.Phones': 'Phone',
  'PersonProfileFields.Addresses': 'Address',
};
const AUTOFILL_ICIMS_VAGUE_WORDS = /^(type|number)$/i;
// "/jobs/90052/some-job" at the start of any iCIMS job address (job, login or form step).
const AUTOFILL_ICIMS_JOB_PATH = /^(\/jobs\/\d+\/[^/]+)\//;
// Work and school blocks (autofill/history.js). "boxes": which box holds what, by its label; they
// are filled in this order (a country can change the state list). "key": what tells one saved
// entry from another, so a block that is already filled is not given a second one.
const AUTOFILL_HISTORY = {
  work: {
    title: 'Job',
    key: ['employer', 'title'],
    boxes: {
      employer: /^(employer|company)( name)?$/i,
      title: /^((job|position) )?title$/i,
      current: /^(i currently work here|current (role|job)|is (this your )?current position\??)$/i,   // before the dates: ticking it can take "To" away
      start: /^(start date|date started|from( date)?)$/i,
      end: /^(end date|date ended|to)$/i,
      country: /^(employer )?country$/i,
      state: /^(employer )?state( ?\/ ?province)?$/i,
      city: /^(employer )?city$/i,
      zip: /^(zip( ?\/ ?postal code)?|postal code)$/i,
      address: /^address$/i,
      location: /^location$/i,
      description: /^((job|role) )?description$|^(responsibilities|achievements)$/i,
    },
  },
  school: {
    title: 'School',
    key: ['school', 'degree'],
    boxes: {
      school: /^(school( or university)?|university|college|institution)$/i,
      other_school: /^other school$/i,
      degree: /^(type of )?degree$/i,
      major: /^(major|field of study|area of study|discipline)$/i,
      minor: /^minor$/i,
      gpa: /^(gpa|overall result \(gpa\))$/i,
      graduated: /^did you graduate\??$/i,
      start: /^(start date|date started|from( date)?)$/i,
      end: /^(end date|date ended|to( \(actual or expected\))?|graduation date)$/i,
    },
  },
};
// The control that makes one more work or school block: "Add", "+ Add another", "Add Education".
const AUTOFILL_ADD_WORDS = /^\+?\s*add\b/i;
const AUTOFILL_ADD_CONTROLS = 'button, a, input[type="button"], input[type="submit"], [role="button"]';
// Workday's section titles on "My Experience", to find each section's "Add".
// A Workday job page: tenant is the first part of the host, site and job follow the language in the path.
const AUTOFILL_WORKDAY_JOB_PAGE = /^\/(?:[a-z]{2}-[A-Z]{2}\/)?([^/]+)\/(job\/.+?)(?:\/apply.*)?$/;
const AUTOFILL_WORKDAY_HOST = /\.myworkdayjobs\.com$/i;
// Workday's own application page asks this for the site's messages (apply confirmation, privacy and
// equal-opportunity texts). They name the hiring company several times and never the vendor. It
// is answered to anyone, with no sign-in and no token.
// Oracle: the calls its pages make for the site's own settings and page texts. The site number in
// them (CX_1001) is not always in the page address, so the calls are found as the page made them.
const AUTOFILL_ORACLE_SITE_TEXT_CALLS = /\/hcmRestApi\/CandidateExperience\/[^/]+\/(?:siteSettings\/|sites\/[^/]+\/page\/)/;
const AUTOFILL_ORACLE_CALL_WAIT_MS = 500;
const AUTOFILL_ORACLE_CALL_WAIT_TRIES = 20;
const AUTOFILL_WORKDAY_INFO_PATH = (tenant, site) => `/wday/calypso/cxs/common/${tenant}/${site}/info`;
const AUTOFILL_WORKDAY_SECTIONS = { work: /^work experience$/i, school: /^education$/i };
// Greenhouse's work and school sections: each holds its blocks and, last, its own "Add another".
// A block's boxes are numbered ("title-0", "school--0").
const AUTOFILL_GREENHOUSE_SECTIONS = { work: '.employment--container', school: '.education--container' };
const AUTOFILL_GREENHOUSE_BLOCKS = '.employment-form, .education--form';
const AUTOFILL_GREENHOUSE_NUMBERED = /-\d+(_\d+)?$/;
// Ashby: a question's wrapper and its title. Some boxes (Location) are not tied to the title.
const AUTOFILL_ASHBY_ENTRY = '.ashby-application-form-field-entry';
const AUTOFILL_ASHBY_TITLE = '.ashby-application-form-question-title';
const AUTOFILL_ASHBY_REQUIRED = '[class*="_required_"]';   // the title of a required question carries this class (its box is not marked)
const AUTOFILL_ASHBY_GROUP = 'fieldset';                      // a checkbox group is its own entry: the title sits inside it
// Lever: a question's wrapper and its title (the page's own <label> also holds the pop-up list of the
// location box). The location box searches as you type: the answer is the result picked, which also
// sets the hidden box that is sent with the application.
const AUTOFILL_LEVER_QUESTION = '.application-question';
const AUTOFILL_LEVER_TITLE = '.application-label';
const AUTOFILL_LEVER_LOCATION = 'input.location-input';
const AUTOFILL_LEVER_LOCATION_PICKED = 'input[type="hidden"][name="selectedLocation"]';
const AUTOFILL_LEVER_LOCATION_RESULTS = '.dropdown-results > *';
// Lever sends the application as a normal form post and then moves to a "thanks" address: no call of
// its own was seen on a real Submit, so only the move to that address proves it.
const AUTOFILL_LEVER_CALLS = {
  done: /\/thanks\/?(\?|$)/i,
};
// Radio buttons or tick boxes that answer one question, and the boxes that hold them.
const AUTOFILL_CHOICE_GROUPS = 'fieldset, [role="radiogroup"], [role="group"], [data-qa="multiple-choice"], [data-qa="checkboxes"], [data-qa="candidatePronounsCheckboxes"]';
const AUTOFILL_MONTHS = ['january', 'february', 'march', 'april', 'may', 'june', 'july', 'august',
  'september', 'october', 'november', 'december'];
// What a dropdown drawn as a button shows while nothing is picked. Stricter than the words above:
// "Choose not to disclose" on such a button is an answer.
const AUTOFILL_BUTTON_EMPTY_WORDS = /^[-—\s]*((select|choose)( one)?)?[-—.…\s]*$/i;
const AUTOFILL_NOT_COMPANY = /^(jobs?|careers?|apply|application|hiring|work|compan(?:y|ies)|logo)$/i;
// Company clues: a name must be said this many times in the page's text to count, a page title is
// cut at these separators, a copyright line ends where the legal sentence starts, and only this
// much text and this many words of a clue are looked at.
const AUTOFILL_CLUE_MIN_MENTIONS = 1;
const AUTOFILL_CLUE_AGREED_FIELDS = 2;   // strong fields holding a whole clue word for word: the name is agreed, never cut
// Where a name may stand, in two layers. The strong layer is tried first and its clues are cut into
// runs of words. The weak layer is tried only when no strong clue is said in the text, and each of
// its clues is used whole, never cut into single words.
const AUTOFILL_CLUE_STRONG_FIELDS = ['ldOrganization', 'ogSite', 'copyright', 'logoAlt', 'fetched'];
const AUTOFILL_CLUE_WEAK_FIELDS = ['titleParts', 'address'];
// A name that is the only candidate is taken as it is, except when it comes from one of these: a
// logo's alt text is often the board's or the program's name, not the company's ("C3 AI Ascend
// Internship Program: Summer 2027"). The model then reads the page and may give the shorter name.
const AUTOFILL_CLUE_HINT_FIELDS = ['logoAlt'];
const AUTOFILL_CLUE_TITLE_SEPARATORS = /\s+(?:at|@|\||[-–—])\s+/i;
const AUTOFILL_CLUE_LEGAL_SENTENCE = /\ball rights\b/i;
const AUTOFILL_CLUE_TEXT_LIMIT = 60000;
// The job page opened out of sight (a page drawn by script): the frame's name, the fewest words
// a page must hold to be more than an empty shell, and how long to wait for it to finish.
const AUTOFILL_CLUE_FRAME_NAME = 'jco-clue-frame';
const AUTOFILL_CLUE_SHELL_CHARS = 500;
const AUTOFILL_CLUE_FRAME_WAIT_MS = 500;
const AUTOFILL_CLUE_FRAME_TRIES = 20;
const AUTOFILL_CLUE_MAX_WORDS = 10;
// A job's title is at most this many words: a longer clue is a sentence, not a title.
const AUTOFILL_TITLE_MAX_WORDS = 15;
// A title clue may open with "Job Application for ..." (words that are no part of a name, then for/to/at):
// that opening is cut. A clue that ends in "Careers" or "Jobs" names a site, not a job.
const AUTOFILL_TITLE_OPENING = /^(?:(?:jobs?|careers?|apply|application|hiring)\s+){1,3}(?:for|to|at)\s+/i;
const AUTOFILL_TITLE_SITE_LABEL = /\b(?:careers?|jobs?)\s*$/i;

// A required box or list with these words is a consent: it is given, and listed in the panel.
const AUTOFILL_CONSENT_WORDS = /\bconsent\b|\backnowledg|\bi (accept|agree|certify|attest)\b|\bterms (and|&) conditions\b|\bterms of (use|service)\b|privacy (notice|policy)|receive .{0,40}\b(sms|text message|whatsapp)/i;
// A required text box with these words asks you to sign: it gets your legal name.
// A date box titled like this holds the day you fill the form in, so it gets the computer's date of that day:
// it changes every day, so it is never a saved answer ("Date", "Today's date", "Date signed").
const AUTOFILL_TODAY_DATE_TITLE = /^(today'?s date|date( (signed|of signature|completed))?|signature date)$/i;
// ...and only where the step also asks for the person's name or signature (a signing block: "Name" and "Date"),
// so a date asked for another reason, with the same short title, is never filled with today's date.
const AUTOFILL_SIGNING_COMPANION = /^(your |full |legal |printed )*name\b|\bsignature\b/i;
const AUTOFILL_SIGN_WORDS = /\bi (hereby )?(certify|attest|acknowledge|agree)\b|\be-?signature\b/i;
const AUTOFILL_CONSENT_ANSWERS = ['yes', 'i accept', 'i agree', 'i consent', 'i acknowledge', 'accept', 'agree',
  'acknowledge'];
