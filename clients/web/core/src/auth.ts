import type { HttpClient } from "./http.js";
import type { TokenPair, UserInfo, UserStatus, UserUpdate } from "./types.js";

export class AuthClient {
  constructor(private readonly http: HttpClient) { }

  async login(username: string, password: string): Promise<TokenPair> {
    const tokens = await this.http.request<TokenPair>("POST", "/login", {
      body: { username, password },
      auth: false,
    });
    this.http.storage.setTokens(tokens);
    return tokens;
  }

  refresh(): Promise<TokenPair> {
    return this.http.refresh();
  }

  register(username: string, password: string): Promise<UserInfo> {
    return this.http.request<UserInfo>("POST", "/register", {
      body: { username, password },
      auth: false,
    });
  }

  logout(): void {
    this.http.storage.clear();
  }

  listUsers(status?: UserStatus): Promise<UserInfo[]> {
    return this.http.request<UserInfo[]>("GET", "/users", {
      query: { status },
    });
  }

  updateUser(id: string, update: UserUpdate): Promise<UserInfo> {
    return this.http.request<UserInfo>(
      "PATCH",
      `/users/${encodeURIComponent(id)}`,
      { body: update },
    );
  }

  deleteUser(id: string): Promise<void> {
    return this.http.request<void>(
      "DELETE",
      `/users/${encodeURIComponent(id)}`,
    );
  }
}