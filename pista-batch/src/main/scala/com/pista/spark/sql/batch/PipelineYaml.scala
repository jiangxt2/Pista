package com.pista.spark.sql.batch

import com.pista.spark.errors.PistaErrors
import com.pista.spark.sql.conf.{CoreConf, SubmitterConf}
import org.yaml.snakeyaml.{LoaderOptions, Yaml}
import org.yaml.snakeyaml.error.YAMLException
import org.yaml.snakeyaml.nodes.{MappingNode, Node, ScalarNode, SequenceNode, Tag}

import java.io.{File, IOException}
import java.math.{BigDecimal, BigInteger}
import java.nio.file.Files
import java.util.Locale
import scala.collection.JavaConverters._

private[batch] object PipelineYaml {
  import CoreConf.Pipeline._

  final case class Parsed(settings: Map[String, String], stages: Seq[MllibStageSpec])

  private val inputFields = Map(
    "sqlFile" -> SubmitterConf.SQL_FILE.key,
    "table" -> inputTable.key,
    "format" -> inputFormat.key,
    "path" -> inputPath.key,
    "schema" -> inputSchema.key,
    "filter" -> inputFilter.key,
    "columns" -> inputColumns.key,
    "materializePath" -> materializePath.key)

  private val outputFields = Map(
    "table" -> outputTable.key,
    "format" -> SubmitterConf.OUTPUT_FORMAT.key,
    "path" -> SubmitterConf.OUTPUT_PATH.key,
    "mode" -> SubmitterConf.OUTPUT_MODE.key,
    "columns" -> outputColumns.key,
    "partitionBy" -> SubmitterConf.OUTPUT_PARTITION_BY.key)

  private val connectorKeys = SubmitterConf.allEntries.iterator.map(_.key).toSet
  private val scalarTags = Set(Tag.STR, Tag.BOOL, Tag.INT, Tag.FLOAT, Tag.TIMESTAMP)

  def invalid(expected: String): IllegalArgumentException =
    PistaErrors.invalidConfigValueError(SubmitterConf.PIPELINE_CONFIG.key, "<set>", expected)

  def read(file: File): Parsed = {
    val name = file.getName.toLowerCase(Locale.ROOT)
    if (!name.endsWith(".yaml") && !name.endsWith(".yml"))
      throw invalid("a file ending in .yaml or .yml")

    val options = new LoaderOptions
    options.setMaxAliasesForCollections(0)
    options.setNestingDepthLimit(20)
    val document = try {
      val reader = Files.newBufferedReader(file.toPath)
      try new Yaml(options).compose(reader)
      finally reader.close()
    } catch {
      case _: IOException => throw invalid("a readable UTF-8 YAML file")
      case _: YAMLException => throw invalid("one valid YAML document")
    }

    val top = fields(document, "pipeline")
    val allowedSections = Set("input", "output", "params", "transformation")
    top.keys.find(key => !allowedSections.contains(key)).foreach { _ =>
      throw invalid("only input, output, params and transformation sections")
    }
    val input = top.get("input")
      .map(node => section(node, "input", inputFields, Set("columns"), inputOptionsPrefix))
      .getOrElse(Map.empty[String, String])
    val output = top.get("output")
      .map(node => section(node, "output", outputFields, Set("columns", "partitionBy"),
        SubmitterConf.OUTPUT_OPTIONS_PREFIX))
      .getOrElse(Map.empty[String, String])
    val params = top.get("params").map(parseParams).getOrElse(Map.empty[String, String])
    val (transformationSettings, stages) = top.get("transformation")
      .map(parseTransformation)
      .getOrElse((Map.empty[String, String], Seq.empty[MllibStageSpec]))
    Parsed(input ++ output ++ params ++ transformationSettings, stages)
  }

  private def parseParams(node: Node): Map[String, String] =
    fields(node, "params").flatMap { case (name, parameter) =>
      if (name.endsWith(SubmitterConf.PARAMS_TYPE_SUFFIX))
        throw invalid("parameter names without a .type suffix")
      val key = SubmitterConf.PARAMS_FULL_PREFIX + name
      parameter match {
        case _: MappingNode =>
          val typed = fields(parameter, "params")
          if (!typed.contains("value") || !typed.keySet.subsetOf(Set("value", "type")))
            throw invalid("parameter mappings with value and optional type")
          typed.map {
            case ("value", node) => key -> scalar(node, "params.value")
            case (_, node) => key.concat(SubmitterConf.PARAMS_TYPE_SUFFIX) ->
              scalar(node, "params.type")
          }
        case _ => Map(key -> scalar(parameter, "params"))
      }
    }

  private def parseTransformation(node: Node): (Map[String, String], Seq[MllibStageSpec]) = {
    val transformation = fields(node, "transformation")
    val supportedFields = Set("processors", "stages")
    transformation.keys.find(key => !supportedFields.contains(key)).foreach { _ =>
      throw invalid(
        "transformation.processors or transformation.stages as the supported transformation fields")
    }
    val settings = transformation.get("processors").map { processors =>
      Map(
        SubmitterConf.PROCESSOR_CLASSES.key -> list(processors, "transformation.processors"),
        SubmitterConf.PROCESSOR_ENABLED.key -> "true")
    }.getOrElse(Map.empty[String, String])
    val stages = transformation.get("stages")
      .map(parseStages)
      .getOrElse(Seq.empty[MllibStageSpec])
    (settings, stages)
  }

  private def parseStages(node: Node): Seq[MllibStageSpec] = node match {
    case sequence: SequenceNode if sequence.getTag == Tag.SEQ && !sequence.getValue.isEmpty =>
      sequence.getValue.asScala.zipWithIndex.map { case (element, index) =>
        val path = s"transformation.stages[$index]"
        val stageFields = fields(element, path)
        stageFields.keys.find(key => key != "name" && key != "params").foreach { _ =>
          throw invalid(s"only name and params under $path")
        }
        val nameNode = stageFields.getOrElse("name", throw invalid(s"a name under $path"))
        val stageName = scalar(nameNode, s"$path.name").trim
        if (stageName.isEmpty)
          throw invalid(s"a non-empty name under $path.name")
        val params = stageFields.get("params").map { paramsNode =>
          fields(paramsNode, s"$path.params").map { case (paramName, valueNode) =>
            paramName -> jsonValue(valueNode, s"$path.params")
          }
        }.getOrElse(Map.empty[String, String])
        MllibStageSpec(stageName, params)
      }.toSeq
    case _ => throw invalid("a non-empty sequence for transformation.stages")
  }

  private def jsonValue(node: Node, path: String): String = node match {
    case value: ScalarNode => jsonScalar(value, path)
    case sequence: SequenceNode if sequence.getTag == Tag.SEQ =>
      sequence.getValue.asScala.map(item => jsonValue(item, path)).mkString("[", ",", "]")
    case mapping: MappingNode if mapping.getTag == Tag.MAP =>
      fields(mapping, path).map { case (key, value) =>
        jsonString(key) + ":" + jsonValue(value, path)
      }.mkString("{", ",", "}")
    case _ => throw invalid(s"a scalar, sequence or mapping for $path")
  }

  private def jsonScalar(node: ScalarNode, path: String): String = {
    val raw = node.getValue
    node.getTag match {
      case Tag.STR => jsonString(raw)
      case Tag.BOOL =>
        raw.toLowerCase(Locale.ROOT) match {
          case "true" | "yes" | "on" => "true"
          case "false" | "no" | "off" => "false"
          case _ => throw invalid(s"a boolean value for $path")
        }
      case Tag.TIMESTAMP => jsonString(raw)
      case Tag.INT =>
        try new BigInteger(raw).toString
        catch {
          case _: NumberFormatException => throw invalid(s"an integer value for $path")
        }
      case Tag.FLOAT =>
        try new BigDecimal(raw).toString
        catch {
          case _: NumberFormatException => throw invalid(s"a numeric value for $path")
        }
      case _ => throw invalid(s"a scalar value for $path")
    }
  }

  private def jsonString(value: String): String = {
    val builder = new StringBuilder(value.length + 2)
    builder.append('"')
    value.foreach {
      case '"' => builder.append("\\\"")
      case '\\' => builder.append("\\\\")
      case '\b' => builder.append("\\b")
      case '\f' => builder.append("\\f")
      case '\n' => builder.append("\\n")
      case '\r' => builder.append("\\r")
      case '\t' => builder.append("\\t")
      case c if c < 0x20 => builder.append(f"\\u${c.toInt}%04x")
      case c => builder.append(c)
    }
    builder.append('"')
    builder.toString
  }

  private def section(
      node: Node,
      name: String,
      entries: Map[String, String],
      lists: Set[String],
      optionsPrefix: String): Map[String, String] =
    fields(node, name).flatMap {
      case ("options", value) =>
        fields(value, s"$name.options").map { case (key, option) =>
          (optionsPrefix + key) -> scalar(option, s"$name.options")
        }
      case (engine @ ("clickhouse" | "doris"), value) if name == "output" =>
        fields(value, s"output.$engine").map { case (key, setting) =>
          val fullKey = s"${SubmitterConf.PREFIX}$engine.$key"
          if (!connectorKeys.contains(fullKey))
            throw invalid(s"declared Pista settings under output.$engine")
          fullKey -> scalar(setting, s"output.$engine")
        }
      case (field, value) =>
        val key = entries.getOrElse(field, throw invalid(s"known fields under $name"))
        val path = s"$name.$field"
        Map(key -> (if (lists.contains(field)) list(value, path) else scalar(value, path)))
    }

  private def fields(node: Node, path: String): Map[String, Node] = node match {
    case mapping: MappingNode if mapping.getTag == Tag.MAP =>
      val entries = mapping.getValue.asScala.map { entry =>
        entry.getKeyNode match {
          case key: ScalarNode if key.getTag == Tag.STR && key.getValue.trim.nonEmpty =>
            key.getValue -> entry.getValueNode
          case _ => throw invalid(s"non-empty string keys under $path")
        }
      }
      val result = entries.toMap
      if (result.size != entries.size) throw invalid(s"unique keys under $path")
      result
    case _ => throw invalid(s"a mapping for $path")
  }

  private def list(node: Node, path: String): String = node match {
    case sequence: SequenceNode if sequence.getTag == Tag.SEQ && !sequence.getValue.isEmpty =>
      sequence.getValue.asScala.map { element =>
        val value = scalar(element, path)
        if (value.trim.isEmpty || value.contains(','))
          throw invalid(s"non-empty values without commas in $path")
        value
      }.mkString(",")
    case _ => throw invalid(s"a non-empty sequence for $path")
  }

  private def scalar(node: Node, path: String): String = node match {
    case value: ScalarNode if scalarTags.contains(value.getTag) => value.getValue
    case _ => throw invalid(s"a scalar value for $path")
  }
}
