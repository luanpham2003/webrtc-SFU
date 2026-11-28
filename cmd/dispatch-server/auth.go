package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/crypto/bcrypt"
)

// Role distinguishes dispatchers (can preempt floors) from members.
type Role string

const (
	RoleDispatcher Role = "dispatcher"
	RoleMember     Role = "member"
)

// User is a registered dispatch-center identity.
type User struct {
	Username     string `json:"username"`
	PasswordHash string `json:"password_hash"`
	Role         Role   `json:"role"`
	DisplayName  string `json:"display_name"`
}

// UserStore holds users in a JSON file with bcrypt-hashed passwords.
type UserStore struct {
	mu    sync.RWMutex
	path  string
	users map[string]User
}

func LoadUsers(path string) (*UserStore, error) {
	s := &UserStore{path: path, users: map[string]User{}}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil // empty store
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(data, &s.users); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	return s, nil
}

func (s *UserStore) Save() error {
	s.mu.RLock()
	data, err := json.MarshalIndent(s.users, "", "  ")
	s.mu.RUnlock()
	if err != nil {
		return err
	}
	return os.WriteFile(s.path, data, 0o600)
}

// Add creates a user with a bcrypt password hash.
func (s *UserStore) Add(username, password string, role Role, displayName string) error {
	if username == "" || password == "" {
		return errors.New("username and password are required")
	}
	if role == "" {
		role = RoleMember
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.users[username]; exists {
		return fmt.Errorf("user %q already exists", username)
	}
	s.users[username] = User{
		Username:     username,
		PasswordHash: string(hash),
		Role:         role,
		DisplayName:  displayName,
	}
	return nil
}

// Authenticate verifies a username/password pair.
func (s *UserStore) Authenticate(username, password string) (User, error) {
	s.mu.RLock()
	u, ok := s.users[username]
	s.mu.RUnlock()
	if !ok {
		return User{}, errors.New("unknown username or wrong password")
	}
	if err := bcrypt.CompareHashAndPassword([]byte(u.PasswordHash), []byte(password)); err != nil {
		return User{}, errors.New("unknown username or wrong password")
	}
	return u, nil
}

// IssueToken signs a short-lived JWT for the user.
func IssueToken(secret []byte, u User, ttl time.Duration) (string, time.Time, error) {
	now := time.Now()
	exp := now.Add(ttl)
	tok, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub":  u.Username,
		"role": string(u.Role),
		"name": u.DisplayName,
		"iat":  now.Unix(),
		"exp":  exp.Unix(),
	}).SignedString(secret)
	return tok, exp, err
}

// ValidateToken verifies a JWT and returns the identity it carries.
func ValidateToken(secret []byte, tokenStr string) (User, error) {
	claims := jwt.MapClaims{}
	_, err := jwt.ParseWithClaims(tokenStr, claims, func(t *jwt.Token) (any, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, errors.New("unexpected signing method")
		}
		return secret, nil
	})
	if err != nil {
		return User{}, fmt.Errorf("invalid token: %w", err)
	}
	sub, _ := claims["sub"].(string)
	if sub == "" {
		return User{}, errors.New("token has no subject")
	}
	role, _ := claims["role"].(string)
	name, _ := claims["name"].(string)
	return User{Username: sub, Role: Role(role), DisplayName: name}, nil
}
