package com.yowaqu.qrcode

import com.google.zxing._
import com.google.zxing.client.j2se.BufferedImageLuminanceSource
import com.google.zxing.common.HybridBinarizer
import org.opencv.core._
import org.opencv.imgcodecs.Imgcodecs
import org.opencv.imgproc.Imgproc

import java.awt.image.BufferedImage
import java.io.{ByteArrayInputStream, File}
import javax.imageio.ImageIO

case class QrChunk(index: Int, total: Int, data: Array[Byte])

object qrCodeToFile {
  nu.pattern.OpenCV.loadLocally()
  // ---------- 解码单张 BufferedImage ----------
  def decodeQrCode(image: BufferedImage): String = {
    val source = new BufferedImageLuminanceSource(image)
    val bitmap = new BinaryBitmap(new HybridBinarizer(source))

    val hints = new java.util.HashMap[DecodeHintType, Any]()
    hints.put(DecodeHintType.CHARACTER_SET, "UTF-8")
    hints.put(DecodeHintType.TRY_HARDER, java.lang.Boolean.TRUE)
    hints.put(DecodeHintType.POSSIBLE_FORMATS,
      java.util.Arrays.asList(BarcodeFormat.QR_CODE))
    // 拍照图不要设 PURE_BARCODE

    val reader = new MultiFormatReader()
    reader.setHints(hints)
    reader.decode(bitmap).getText
  }

  // ---------- OpenCV 预处理：灰度 -> 中值去噪 -> 自适应二值化 ----------
  def preprocess(file: File): BufferedImage = {
    val src = Imgcodecs.imread(file.getAbsolutePath)
    if (src.empty()) throw new IllegalArgumentException(s"OpenCV 读取失败: ${file.getName}")

    val gray = new Mat()
    val denoised = new Mat()
    val binary = new Mat()

    Imgproc.cvtColor(src, gray, Imgproc.COLOR_BGR2GRAY)
    Imgproc.medianBlur(gray, denoised, 3)
    Imgproc.adaptiveThreshold(
      denoised, binary, 255,
      Imgproc.ADAPTIVE_THRESH_GAUSSIAN_C,
      Imgproc.THRESH_BINARY,
      15, 3
    )

    // 保存中间图，方便肉眼确认二值化效果
    val processedPath = new File(file.getParent, "processed_" + file.getName).getAbsolutePath
    Imgcodecs.imwrite(processedPath, binary)

    val matOfByte = new MatOfByte()
    Imgcodecs.imencode(".png", binary, matOfByte)
    ImageIO.read(new ByteArrayInputStream(matOfByte.toArray))
  }

  // ---------- 解码文件：先原图，失败再预处理 ----------
  def decodeFile(file: File): String = {
    if (!file.exists() || file.length() == 0L)
      throw new IllegalArgumentException(s"文件不存在或为空: ${file.getName}")

    val image = ImageIO.read(file)
    if (image == null)
      throw new IllegalArgumentException(s"ImageIO 无法读取，可能不是有效图片: ${file.getName}")

    try {
      decodeQrCode(image)
    } catch {
      case _: NotFoundException =>
        decodeQrCode(preprocess(file))
    }
  }

  // ---------- 解析单块头部 + Hex 数据 ----------
  def parseChunk(rawText: String): QrChunk = {
    require(rawText.length >= 8, s"二维码内容过短: $rawText")
    val index = Integer.parseInt(rawText.substring(0, 4), 16)
    val total = Integer.parseInt(rawText.substring(4, 8), 16)
    val hexData = rawText.substring(8)
    require(hexData.length % 2 == 0, s"Hex 数据长度异常: ${hexData.length}")
    val data = hexData.grouped(2).map(Integer.parseInt(_, 16).toByte).toArray
    QrChunk(index, total, data)
  }

  // ---------- 重组文件 ----------
  def reassembleFile(imageDir: File, outputFile: File): Unit = {
    val qrFiles = Option(imageDir.listFiles())
      .getOrElse(throw new IllegalArgumentException(s"目录不存在或不可读: ${imageDir.getAbsolutePath}"))
      .filter(f => f.isFile && f.getName.toLowerCase.endsWith(".png")
        && !f.getName.startsWith("processed_") && !f.getName.startsWith("failed_"))
      .sortBy(_.getName)

    require(qrFiles.nonEmpty, s"目录下没有 png 图片: ${imageDir.getAbsolutePath}")

    val failed = scala.collection.mutable.ArrayBuffer.empty[(String, String)]
    val chunks = qrFiles.flatMap { file =>
      try {
        val raw = decodeFile(file)
        Some(parseChunk(raw))
      } catch {
        case e: Throwable =>
          failed += (file.getName -> s"${e.getClass.getSimpleName}: ${Option(e.getMessage).getOrElse("(no message)")}")
          None
      }
    }.sortBy(_.index)

    if (failed.nonEmpty) {
      println(s"以下 ${failed.size} 张图片解码失败：")
      failed.foreach { case (name, msg) => println(s"  - $name : $msg") }
    }

    require(chunks.nonEmpty, "没有成功解码任何二维码")

    val total = chunks.head.total
    val indices = chunks.map(_.index).toSet
    val missing = (0 until total).filterNot(indices.contains)
    require(missing.isEmpty, s"缺少块编号: ${missing.mkString(", ")}")
    require(chunks.size == total, s"块数量不匹配: 期望 $total, 实际 ${chunks.size}")

    val merged = chunks.sortBy(_.index).flatMap(_.data)

    val gzipIn = new java.util.zip.GZIPInputStream(new java.io.ByteArrayInputStream(merged))
    try {
      java.nio.file.Files.copy(
        gzipIn,
        outputFile.toPath,
        java.nio.file.StandardCopyOption.REPLACE_EXISTING
      )
    } finally {
      gzipIn.close()
    }

    println(s"还原完成: ${outputFile.getAbsolutePath}, 共 ${merged.length} 字节")
  }

  def main(args: Array[String]): Unit = {
    val out = new File("C:/Users/Administrator/Desktop/tmp/qr/qr.txt")
    val imagePath = "C:/Users/Administrator/Desktop/tmp/qr"
    val imageFile = new File(imagePath)
    reassembleFile(imageFile, out)
  }
}