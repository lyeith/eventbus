// Local managed-login sign-in page. Cognito's hosted pages, branding and
// localization are not emulated: this plain username/password form is a
// development adapter. Authorization validation, the password check and code
// issuance belong to the core in oauth.go and auth.go.
package cognito

import (
	"html/template"
	"net/http"

	"github.com/rs/zerolog/log"
)

var managedLoginPage = template.Must(template.New("login").Parse(`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Sign in</title>
<style>
body { font-family: system-ui, sans-serif; max-width: 22rem; margin: 4rem auto; padding: 0 1rem; }
label { display: block; margin-top: 1rem; }
input { width: 100%; box-sizing: border-box; padding: 0.5rem; }
button { margin-top: 1.5rem; padding: 0.5rem 1rem; }
.error { color: #a00; }
.note { color: #666; font-size: 0.85rem; margin-top: 2rem; }
</style>
</head>
<body>
<h1>Sign in</h1>
{{if .Error}}<p class="error" role="alert">{{.Error}}</p>{{end}}
<form method="post" action="{{.Action}}">
<label for="username">Username</label>
<input id="username" name="username" autocomplete="username" value="{{.Username}}" required>
<label for="password">Password</label>
<input id="password" name="password" type="password" autocomplete="current-password" required>
<button type="submit">Sign in</button>
</form>
<p class="note">EventBus local managed login for app client {{.ClientID}}.</p>
</body>
</html>
`))

type managedLoginView struct {
	Action, ClientID, Username, Error string
}

// serveLoginPage renders the form (GET) and checks a submitted sign-in
// (POST). Either request first revalidates the authorization parameters.
func (s *Handler) serveLoginPage(w http.ResponseWriter, r *http.Request) {
	request, failure, err := s.parseAuthorizationRequest(r.Context(), r.URL.Query())
	if err != nil {
		log.Error().Err(err).Msg("managed login request failed")
		writeOAuthErrorPage(w, http.StatusInternalServerError, "server_error", "")
		return
	}
	if failure != nil {
		writeAuthorizationFailure(w, r, failure)
		return
	}
	view := managedLoginView{Action: "/login?" + r.URL.RawQuery, ClientID: request.client.ID, Username: request.loginHint}
	if r.Method != http.MethodPost {
		renderManagedLogin(w, http.StatusOK, view)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, oauthFormBodyLimit)
	if err := r.ParseForm(); err != nil {
		view.Error = "The sign-in form could not be read."
		renderManagedLogin(w, http.StatusBadRequest, view)
		return
	}
	login, password := r.PostForm.Get("username"), r.PostForm.Get("password")
	view.Username = login
	if login == "" || password == "" {
		view.Error = "Enter your username and password."
		renderManagedLogin(w, http.StatusBadRequest, view)
		return
	}
	location, refusal, err := s.completeManagedSignIn(r.Context(), request, login, password)
	if err != nil {
		log.Error().Err(err).Msg("managed login sign-in failed")
		writeAuthorizationFailure(w, r, &authorizationFailure{redirectURI: request.redirectURI, state: request.state, code: "server_error"})
		return
	}
	if refusal != nil {
		view.Error = refusal.message
		renderManagedLogin(w, http.StatusBadRequest, view)
		return
	}
	http.Redirect(w, r, location, http.StatusFound)
}

func renderManagedLogin(w http.ResponseWriter, status int, view managedLoginView) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Frame-Options", "DENY")
	w.WriteHeader(status)
	if err := managedLoginPage.Execute(w, view); err != nil {
		log.Error().Err(err).Msg("render managed login page")
	}
}
