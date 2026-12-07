# Interaktywne logowanie SSH: po załadowaniu środowiska (spark-env.sh) przechodzimy na zsh z oh-my-zsh.
# Powłoka w LDAP to /bin/bash, więc nie zmieniamy LDAP-a. NO_ZSH=1 zostawia bash.
# pusty ~/.zshrc wyłącza kreator zsh-newuser-install (i jest miejscem na własne ustawienia)
[ -e "$HOME/.zshrc" ] || echo '# własne ustawienia zsh (wspólna konfiguracja: /etc/zsh/zshrc)' > "$HOME/.zshrc" 2>/dev/null
case $- in
  *i*) [ -z "${ZSH_VERSION:-}" ] && [ -z "${NO_ZSH:-}" ] && [ -x /usr/bin/zsh ] && exec /usr/bin/zsh ;;
esac
