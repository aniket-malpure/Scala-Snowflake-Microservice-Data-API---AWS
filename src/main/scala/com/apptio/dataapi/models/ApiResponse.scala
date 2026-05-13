package com.apptio.dataapi.models

import io.circe.{Encoder, Json}
import io.circe.generic.semiauto._
import io.circe.syntax._

// ---------------------------------------------------------------------------
// Pagination / tracing metadata included in every response
// ---------------------------------------------------------------------------
final case class ResponseMeta(
  requestId:  String,
  totalCount: Long,
  page:       Int,
  pageSize:   Int
)

object ResponseMeta {
  implicit val encoder: Encoder[ResponseMeta] = deriveEncoder[ResponseMeta]
}

// ---------------------------------------------------------------------------
// Generic response envelope – success wraps data, failure wraps an error message
// ---------------------------------------------------------------------------
final case class ApiResponse[T](
  success: Boolean,
  data:    Option[T],
  error:   Option[String],
  meta:    ResponseMeta
)

object ApiResponse {

  def success[T: Encoder](data: T, meta: ResponseMeta): ApiResponse[T] =
    ApiResponse(success = true, data = Some(data), error = None, meta = meta)

  def failure[T](message: String, meta: ResponseMeta): ApiResponse[T] =
    ApiResponse(success = false, data = None, error = Some(message), meta = meta)

  /** Circe encoder: serialises data field using the in-scope T encoder */
  implicit def encoder[T: Encoder]: Encoder[ApiResponse[T]] =
    Encoder.instance { resp =>
      Json.obj(
        "success" -> resp.success.asJson,
        "data"    -> resp.data.asJson,
        "error"   -> resp.error.asJson,
        "meta"    -> resp.meta.asJson
      )
    }
}
