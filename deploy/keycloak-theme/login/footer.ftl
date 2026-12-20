<#macro content>
<#--
  Poldrix: "Not you? Sign out and sign in as someone else". A directory remembers who signed in in this browser (the test
  directory for 7 days, Okta or Google as they choose), so Keycloak's own "Restart login" only brings back the same person:
  someone asked for another person's passkey or code, or told that person has no account here, had no way out. The link
  is the directory's own sign-out, back to Studio's front door (a new sign-in, at the directory's form). Its address is
  the realm's message poldrixSignOutUrl, which deploy/init.sh sets while a directory is connected (and removes when none
  is): without one, nothing is shown, and Keycloak's own pages are as they were.
  Shown where a person is already known (the steps after the username: passkey, code, recovery code, choosing between
  them) and on the error page of a sign-in to one of the apps (the directory's person has no account here; not on errors
  where no app was named, which no other account would mend).
  (Each interpolation's dollar sign is doubled: the deploy inlines this file into the stack as a compose template, which
  makes a doubled one single again: scripts/render_compose.py.)
-->
<#assign poldrixSignOut = msg("poldrixSignOutUrl")>
<#if poldrixSignOut?starts_with("https://") && ((auth?has_content && auth.showUsername()) || ((pageId!"") == "error" && client?has_content))>
  <div id="poldrix-switch-account" class="$${properties.kcFormGroupClass!}" style="text-align:center;padding-bottom:1.5rem">
    <#if auth?has_content && auth.showUsername() && auth.attemptedUsername?has_content>$${msg("poldrixNotYou", auth.attemptedUsername)}<#else>$${msg("poldrixNotYouAnon")}</#if>
    <a id="poldrix-sign-out" href="$${poldrixSignOut}">$${msg("poldrixSignOut")}</a>
  </div>
</#if>
</#macro>
