use crate::{
    db::DatabaseError,
    server::auth::{AuthProvider, Role, UserInfo, UserStatus, UserUpdate},
};
use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier};
use axum::http::StatusCode;
use mongodb::{
    Client, Collection, IndexModel,
    bson::{Document, doc, oid::ObjectId, to_bson},
    error::{ErrorKind, WriteFailure},
    options::{IndexOptions, ReturnDocument},
};
use serde::{Deserialize, Serialize};
use tokio::task;
use tracing::{error, info, warn};

#[derive(Serialize, Deserialize)]
struct UserDoc {
    #[serde(rename = "_id")]
    id: String,
    username: String,
    password_hash: String,
    status: UserStatus,
    role: Role,
}

impl From<UserDoc> for UserInfo {
    fn from(doc: UserDoc) -> Self {
        Self { id: doc.id, username: doc.username, status: doc.status, role: doc.role }
    }
}

#[derive(Clone)]
pub struct MongoAuth {
    db: mongodb::Database,
}

impl MongoAuth {
    pub async fn new(name: String, connection_string: String) -> Result<Self, DatabaseError> {
        let client = Client::with_uri_str(connection_string).await.map_err(|e| DatabaseError::Connection(e.to_string()))?;
        let db = client.database(&name);

        let unique = IndexOptions::builder().unique(true).build();
        let username_index = IndexModel::builder().keys(doc! { "username": 1 }).options(unique).build();
        db.collection::<Document>("users").create_index(username_index).await?;

        Ok(Self { db })
    }

    pub async fn from_env() -> Result<Self, DatabaseError> {
        let name = std::env::var("USERS_DB_NAME").unwrap_or_else(|_| "coco_users".to_owned());
        let connection_string = std::env::var("USERS_DB_URI").unwrap_or_else(|_| {
            let host = std::env::var("USERS_DB_HOST").unwrap_or_else(|_| "localhost".to_owned());
            let port = std::env::var("USERS_DB_PORT").unwrap_or_else(|_| "27017".to_owned());
            format!("mongodb://{host}:{port}/{name}")
        });

        let auth = Self::new(name, connection_string).await?;

        let initial_username = std::env::var("INITIAL_ADMIN_USERNAME").unwrap_or_else(|_| "admin".to_owned());
        let initial_password = match std::env::var("INITIAL_ADMIN_PASSWORD") {
            Ok(pwd) => pwd,
            Err(_) => {
                warn!("INITIAL_ADMIN_PASSWORD not set, falling back to default password");
                "admin".to_owned()
            }
        };
        auth.ensure_admin(&initial_username, &initial_password).await?;

        Ok(auth)
    }

    pub async fn ensure_admin(&self, username: &str, password: &str) -> Result<(), DatabaseError> {
        let admins = self.users().count_documents(doc! { "role.role": "admin" }).await?;
        if admins > 0 {
            return Ok(());
        }

        let password_hash = hash_password(password.to_owned()).await.map_err(|e| DatabaseError::Serialization(e))?;

        let admin = UserDoc {
            id: ObjectId::new().to_hex(),
            username: username.to_owned(),
            password_hash,
            status: UserStatus::Active,
            role: Role::Admin,
        };

        self.users().insert_one(admin).await?;
        info!("Created initial admin user '{username}'");
        Ok(())
    }

    fn users(&self) -> Collection<UserDoc> {
        self.db.collection::<UserDoc>("users")
    }
}

impl AuthProvider for MongoAuth {
    async fn authenticate(&self, username: &str, password: &str) -> Result<UserInfo, StatusCode> {
        let user = self
            .users()
            .find_one(doc! { "username": username })
            .await
            .map_err(|e| {
                error!("Auth DB error during login: {e}");
                StatusCode::INTERNAL_SERVER_ERROR
            })?
            .ok_or(StatusCode::UNAUTHORIZED)?;

        let valid = verify_password(password.to_owned(), user.password_hash.clone()).await?;
        if !valid {
            return Err(StatusCode::UNAUTHORIZED);
        }

        Ok(user.into())
    }

    async fn get_user(&self, user_id: &str) -> Result<UserInfo, StatusCode> {
        let user = self
            .users()
            .find_one(doc! { "_id": user_id })
            .await
            .map_err(|e| {
                error!("Auth DB error fetching user '{user_id}': {e}");
                StatusCode::INTERNAL_SERVER_ERROR
            })?
            .ok_or(StatusCode::UNAUTHORIZED)?;

        Ok(user.into())
    }

    async fn register(&self, username: &str, password: &str) -> Result<UserInfo, StatusCode> {
        let password_hash = hash_password(password.to_owned()).await.map_err(|e| {
            error!("Password hashing failed: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

        let doc = UserDoc {
            id: ObjectId::new().to_hex(),
            username: username.to_owned(),
            password_hash,
            status: UserStatus::Pending,
            role: Role::User { grants: Vec::new() },
        };

        self.users().insert_one(&doc).await.map_err(|e| match e.kind.as_ref() {
            ErrorKind::Write(WriteFailure::WriteError(we)) if we.code == 11000 => StatusCode::CONFLICT,
            _ => {
                error!("Auth DB error registering user '{username}': {e}");
                StatusCode::INTERNAL_SERVER_ERROR
            }
        })?;

        Ok(doc.into())
    }

    async fn list_users(&self, status: Option<UserStatus>) -> Result<Vec<UserInfo>, StatusCode> {
        let filter = match status {
            Some(s) => doc! { "status": to_bson(&s).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)? },
            None => doc! {},
        };

        let mut cursor = self.users().find(filter).await.map_err(|e| {
            error!("Auth DB error listing users: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

        let mut users = Vec::new();
        while cursor.advance().await.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)? {
            let user = cursor.deserialize_current().map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            users.push(user.into());
        }

        Ok(users)
    }

    async fn update_user(&self, user_id: &str, update: UserUpdate) -> Result<UserInfo, StatusCode> {
        let mut set_doc = Document::new();
        if let Some(status) = update.status {
            set_doc.insert("status", to_bson(&status).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?);
        }
        if let Some(role) = update.role {
            set_doc.insert("role", to_bson(&role).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?);
        }

        if set_doc.is_empty() {
            let user = self.users().find_one(doc! { "_id": user_id }).await.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?.ok_or(StatusCode::NOT_FOUND)?;
            return Ok(user.into());
        }

        let updated = self
            .users()
            .find_one_and_update(doc! { "_id": user_id }, doc! { "$set": set_doc })
            .return_document(ReturnDocument::After)
            .await
            .map_err(|e| {
                error!("Auth DB error updating user '{user_id}': {e}");
                StatusCode::INTERNAL_SERVER_ERROR
            })?
            .ok_or(StatusCode::NOT_FOUND)?;

        Ok(updated.into())
    }

    async fn delete_user(&self, user_id: &str) -> Result<(), StatusCode> {
        let res = self.users().delete_one(doc! { "_id": user_id }).await.map_err(|e| {
            error!("Auth DB error deleting user '{user_id}': {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

        if res.deleted_count == 0 {
            return Err(StatusCode::NOT_FOUND);
        }

        Ok(())
    }
}

async fn hash_password(password: String) -> Result<String, String> {
    task::spawn_blocking(move || Argon2::default().hash_password(password.as_bytes()).map(|h| h.to_string()).map_err(|e| e.to_string())).await.map_err(|e| e.to_string())?
}

async fn verify_password(password: String, hash: String) -> Result<bool, StatusCode> {
    task::spawn_blocking(move || {
        let Ok(parsed) = PasswordHash::new(&hash) else {
            return false;
        };
        Argon2::default().verify_password(password.as_bytes(), &parsed).is_ok()
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}
