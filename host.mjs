// Magpie treats a package with only a page as page-only and does not load its
// gateway hook until a request arrives. This tiny host entry makes the hook
// start with the plugin while keeping the request hook in its declared module.
import "./engram.hooks.mjs";

export default {};
